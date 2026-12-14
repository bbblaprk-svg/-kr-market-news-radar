"""R10 unit tests: LS invalid token is reissued and retried instead of restarting the process."""
from __future__ import annotations

import os
import time
import unittest

from . import ls_auth_recovery_r9 as r9
from . import ls_token_refresh_r10 as r10


class _Resp:
    def __init__(self, status_code, payload=None, text=""):
        self.status_code = status_code
        self._payload = payload or {}
        self.text = text
        self.closed = False

    def json(self):
        return self._payload

    def close(self):
        self.closed = True


class _Session:
    """Fake LS HTTP session: token endpoint plus one TR endpoint."""

    def __init__(self, *, token_status=200, tr_responses=None):
        self.token_status = token_status
        self.tr_responses = list(tr_responses or [])
        self.token_calls = 0
        self.tr_calls = []
        self.post = self._post

    def _post(self, url, headers=None, json=None, data=None, timeout=None, **kwargs):
        headers = headers or {}
        if r10._is_token_url(url):
            self.token_calls += 1
            if self.token_status != 200:
                return _Resp(self.token_status, text='{"msg":"token denied"}')
            return _Resp(200, {"access_token": f"T{self.token_calls}", "expires_in": 86400})
        self.tr_calls.append(dict(headers))
        if not self.tr_responses:
            return _Resp(200, {"ok": True})
        status, text = self.tr_responses.pop(0)
        return _Resp(status, text=text)


INVALID = (500, '{"rsp_cd":"IGW00121","rsp_msg":"유효하지 않은 token 입니다."}')


def _client(cls, session, token="OLD"):
    client = cls()
    client.app_key = "k"
    client.app_secret = "s"
    client.s = session
    client.token = token
    client.token_expire_monotonic = time.monotonic() + 3600
    r10._harden(client)
    return client


class TokenRefreshTests(unittest.TestCase):
    def setUp(self):
        os.environ["LS_TOKEN_REFRESH_COOLDOWN_SECONDS"] = "0"
        os.environ["LS_TR_RETRIES"] = "0"
        for cls in r10._provider_classes():
            r10._patch_class(cls)
        from 전체시장_알파하이킨아시_KIS_LS_스캐너_V1_0 import LSProvider  # type: ignore
        from 오백종목_유동성군집_선정엔진_V1_0 import AdaptiveLSProvider  # type: ignore

        self.LSProvider = LSProvider
        self.AdaptiveLSProvider = AdaptiveLSProvider

    def tearDown(self):
        os.environ.pop("LS_TR_RETRIES", None)

    def test_invalid_token_is_reissued_and_request_replayed(self):
        session = _Session(tr_responses=[INVALID, (200, "")])
        client = _client(self.LSProvider, session)
        response = client._post_tr("/stock/chart", "t8412", {})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(session.token_calls, 1)
        self.assertEqual(len(session.tr_calls), 2)
        self.assertEqual(session.tr_calls[0]["authorization"], "Bearer OLD")
        self.assertEqual(session.tr_calls[1]["authorization"], "Bearer T1")
        self.assertEqual(client.token, "T1")

    def test_adaptive_provider_recovers_without_giving_up(self):
        session = _Session(tr_responses=[INVALID, (200, "")])
        client = _client(self.AdaptiveLSProvider, session)
        response = client._post_tr("/stock/chart", "t8412", {})
        self.assertEqual(response.status_code, 200)
        self.assertEqual(session.token_calls, 1)
        # The retry loop never sees a transient 500: the session recovered first.
        self.assertEqual(len(session.tr_calls), 2)

    def test_failed_reissue_leaves_original_error_for_r9_restart(self):
        session = _Session(token_status=500, tr_responses=[INVALID])
        client = _client(self.AdaptiveLSProvider, session)
        scheduled = []
        r9._patch_ls_client(client, schedule=lambda reason: scheduled.append(reason))
        with self.assertRaises(Exception) as ctx:
            client._post_tr("/stock/chart", "t8412", {})
        self.assertTrue(r10.is_invalid_token_text(ctx.exception))
        self.assertEqual(session.token_calls, 1)
        self.assertEqual(len(scheduled), 1, "R9 restart must remain the last resort")
        self.assertIn("IGW00121", scheduled[0])

    def test_non_token_error_is_not_reissued(self):
        session = _Session(tr_responses=[(400, '{"rsp_cd":"IGW00201","rsp_msg":"호출 거래건수를 초과하였습니다."}')])
        client = _client(self.LSProvider, session)
        with self.assertRaises(Exception):
            client._post_tr("/stock/chart", "t8412", {})
        self.assertEqual(session.token_calls, 0)
        self.assertEqual(len(session.tr_calls), 1)

    def test_token_lifetime_is_capped(self):
        session = _Session()
        client = _client(self.LSProvider, session, token=None)
        client._ensure_token()
        remaining = client.token_expire_monotonic - time.monotonic()
        self.assertLessEqual(remaining, r10.max_token_age_seconds() + 5)
        self.assertGreater(remaining, 600)

    def test_max_age_env_is_bounded(self):
        os.environ["LS_TOKEN_MAX_AGE_SECONDS"] = "60"
        try:
            self.assertEqual(r10.max_token_age_seconds(), 600.0)
        finally:
            os.environ.pop("LS_TOKEN_MAX_AGE_SECONDS", None)

    def test_preopen_schedule_parsing(self):
        os.environ["LS_TOKEN_PREOPEN_KST"] = "06:55"
        try:
            self.assertEqual(r10._preopen_seconds(), 6 * 3600 + 55 * 60)
            os.environ["LS_TOKEN_PREOPEN_KST"] = "off"
            self.assertIsNone(r10._preopen_seconds())
            os.environ["LS_TOKEN_PREOPEN_KST"] = "not-a-time"
            self.assertIsNone(r10._preopen_seconds())
        finally:
            os.environ.pop("LS_TOKEN_PREOPEN_KST", None)


if __name__ == "__main__":
    unittest.main()
