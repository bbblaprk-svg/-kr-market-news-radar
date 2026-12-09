"""Run a bounded, isolated KIS archive/resume canary. Never starts on import."""
import argparse
import asyncio
import fcntl
import json
import logging
import os
from pathlib import Path

from .nxt_minute_producer import collect


async def execute(args, client, broker_error):
    async def request(*a, **kw):
        try:
            return await client._request_json(*a, **kw)
        except broker_error as exc:
            # The producer already has a circuit breaker and does not log response data.
            raise OSError("KIS_REQUEST_FAILED") from exc

    try:
        return await collect(request, args.out / "closed_minutes.sqlite3",
                             args.codes, args.day, args.first, args.last,
                             budget=args.budget, pause=3, deadline=args.deadline)
    finally:
        await client.aclose()


def run():
    parser = argparse.ArgumentParser()
    parser.add_argument("--day", required=True)
    parser.add_argument("--first", required=True)
    parser.add_argument("--last", required=True)
    parser.add_argument("--out", required=True, type=Path)
    parser.add_argument("--budget", type=int, required=True)
    parser.add_argument("--deadline", type=int, default=90)
    parser.add_argument("codes", nargs="+")
    args = parser.parse_args()
    if not 1 <= args.budget <= len(args.codes) <= 15 or not 10 <= args.deadline <= 120:
        parser.error("canary is limited to 15 symbols and 120 seconds")
    root = Path("/app/data/minute-validation")
    if not os.path.ismount("/app/data") or args.out.is_symlink() or args.out.resolve().parent != root:
        parser.error("a dedicated subfolder on the KIS persistent disk is required")
    args.out.mkdir(mode=0o700, exist_ok=True)
    with (args.out / "canary.lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(json.dumps({"canary": "ALREADY_RUNNING"}), flush=True)
            return 3
        from app.config import settings
        from app.kis.client import KISAPIError, KISClient
        if not (settings.kis_app_key and settings.kis_app_secret and
                settings.kis_rest_base_url.rstrip("/") == "https://openapi.koreainvestment.com:9443"):
            print(json.dumps({"canary": "KIS_READ_CONFIG_UNAVAILABLE"}), flush=True)
            return 4
        logging.disable(logging.CRITICAL)
        try:
            result = asyncio.run(execute(args, KISClient(), KISAPIError))
        except Exception as exc:
            print(json.dumps({"canary": "FAILED", "type": type(exc).__name__}), flush=True)
            return 5
        print(json.dumps(result, sort_keys=True), flush=True)
        return 0 if result["states"].get("UNVERIFIED", 0) == 0 else 6


if __name__ == "__main__":
    raise SystemExit(run())
