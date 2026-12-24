"""Fail-closed additive integration into the existing HTTP handler.
Collector functions untouched. Also installs the independent US_PRE_NXT_SYNC sidecar
and TOPDOWN_ZERO_BASE_FULLSCAN_V2 runtime adapter.
"""
from pathlib import Path
import sys

try:
    from .apply_limit_attack_live_v1 import patch_all as _limit_attack_patch_all
    from .apply_runtime_resource_guard_r2 import patch_all as _runtime_resource_guard_patch_all
    from .apply_candidate_visibility_repair_r5 import patch_all as _candidate_visibility_patch_all
    from .runtime_hotfix_v10 import compose_dashboard_file as _compose_dashboard_file, dashboard_composition_selftest as _dashboard_composition_selftest
    from .nxt_lane_repair_r8_3_1 import patch_dashboard_file as _nxt_r8_patch_dashboard, selftest as _nxt_r8_selftest
    from .ls_auth_recovery_r9 import selftest as _ls_auth_recovery_selftest
    from .ls_token_refresh_r10 import install as _ls_token_refresh_install, selftest as _ls_token_refresh_selftest
    from .runtime_slim_r11 import apply as _runtime_slim_apply, selftest as _runtime_slim_selftest
    from .krx_session_calendar_r11 import apply as _krx_session_calendar_apply, selftest as _krx_session_calendar_selftest
    from .runtime_memguard_r12 import apply as _memguard_apply, selftest as _memguard_selftest
    from .volume_bridge_memcap_r12 import apply as _volume_memcap_apply, selftest as _volume_memcap_selftest
except ImportError:
    from apply_limit_attack_live_v1 import patch_all as _limit_attack_patch_all
    from apply_runtime_resource_guard_r2 import patch_all as _runtime_resource_guard_patch_all
    from apply_candidate_visibility_repair_r5 import patch_all as _candidate_visibility_patch_all
    from runtime_hotfix_v10 import compose_dashboard_file as _compose_dashboard_file, dashboard_composition_selftest as _dashboard_composition_selftest
    from nxt_lane_repair_r8_3_1 import patch_dashboard_file as _nxt_r8_patch_dashboard, selftest as _nxt_r8_selftest
    from ls_auth_recovery_r9 import selftest as _ls_auth_recovery_selftest
    from ls_token_refresh_r10 import install as _ls_token_refresh_install, selftest as _ls_token_refresh_selftest
    from runtime_slim_r11 import apply as _runtime_slim_apply, selftest as _runtime_slim_selftest
    from krx_session_calendar_r11 import apply as _krx_session_calendar_apply, selftest as _krx_session_calendar_selftest
    from runtime_memguard_r12 import apply as _memguard_apply, selftest as _memguard_selftest
    from volume_bridge_memcap_r12 import apply as _volume_memcap_apply, selftest as _volume_memcap_selftest

MARK='OPERATIONS_PROJECTION_V1'
SYNC_MARK='US_PRE_NXT_SYNC_V1_HOOK'
NXT_R8_MARK='NXT_LANE_REPAIR_R8_HOOK'
LS_AUTH_MARK='LS_AUTH_RECOVERY_R9_HOOK'
LS_TOKEN_MARK='LS_TOKEN_REFRESH_R10_HOOK'
TOPDOWN_V2_MARK='TOPDOWN_ZERO_BASE_FULLSCAN_V2_HOOK'


def _install_ls_auth_hook(source: str) -> str:
    hook=(
        '# '+LS_AUTH_MARK+'\n'
        'from operations.ls_auth_recovery_r9 import install as _ls_auth_recovery_install\n'
        '_ls_auth_recovery_install(globals())\n'
    )
    if LS_AUTH_MARK in source:
        expected='from operations.ls_auth_recovery_r9 import install as _ls_auth_recovery_install\n'
        if source.count(expected) != 1:
            raise RuntimeError('LS_AUTH_RECOVERY_R9 existing hook import mismatch')
        return source
    anchor='from operations.runtime_hotfix_v10 import apply as _operations_runtime_hotfix_v10\n'
    if source.count(anchor) != 1:
        raise RuntimeError('LS_AUTH_RECOVERY_R9 runtime anchor mismatch')
    return source.replace(anchor, hook+anchor, 1)


def _install_ls_token_refresh_hook(source: str) -> str:
    """R10 sits right after R9: reissue+retry first, restart stays last resort."""
    hook=(
        '# '+LS_TOKEN_MARK+'\n'
        'from operations.ls_token_refresh_r10 import install as _ls_token_refresh_install\n'
        '_ls_token_refresh_install(globals())\n'
    )
    if LS_TOKEN_MARK in source:
        expected='from operations.ls_token_refresh_r10 import install as _ls_token_refresh_install\n'
        if source.count(expected) != 1:
            raise RuntimeError('LS_TOKEN_REFRESH_R10 existing hook import mismatch')
        return source
    anchor='_ls_auth_recovery_install(globals())\n'
    if source.count(anchor) != 1:
        raise RuntimeError('LS_TOKEN_REFRESH_R10 r9 anchor mismatch')
    return source.replace(anchor, anchor+hook, 1)


def _install_nxt_r8_hook(source: str) -> str:
    legacy_imports=(
        'from operations.nxt_lane_repair_r8 import apply as _nxt_lane_repair_r8_apply\n',
        'from operations.nxt_lane_repair_r8_1 import apply as _nxt_lane_repair_r8_apply\n',
        'from operations.nxt_lane_repair_r8_2 import apply as _nxt_lane_repair_r8_apply\n',
        'from operations.nxt_lane_repair_r8_3 import apply as _nxt_lane_repair_r8_apply\n',
        'from operations.nxt_lane_repair_r8_3_1 import apply as _nxt_lane_repair_r8_apply\n',
    )
    new_import='from operations.nxt_lane_repair_r8_3_1 import apply as _nxt_lane_repair_r8_apply\n'
    if NXT_R8_MARK in source:
        hits=[x for x in legacy_imports if x in source]
        if len(hits) > 1:
            raise RuntimeError('NXT_R8_3_1 duplicate legacy imports')
        if hits:
            source=source.replace(hits[0],new_import,1)
        if source.count(new_import) != 1:
            raise RuntimeError('NXT_R8_3_1 existing hook import mismatch')
        return source
    anchor='from operations.integration import attach as _operations_attach\n'
    if source.count(anchor) != 1:
        raise RuntimeError('NXT_R8 attach anchor mismatch')
    hook=(
        '# '+NXT_R8_MARK+'\n'
        'from operations import engine as _operations_engine\n'
        +new_import+
        '_nxt_lane_repair_r8_apply(_operations_engine)\n'
        +anchor
    )
    return source.replace(anchor, hook, 1)


def _install_topdown_v2_hook(source: str) -> str:
    """Attach the V2 runtime only after OPERATIONS and US_PRE_NXT are installed."""
    hook=(
        '# '+TOPDOWN_V2_MARK+'\n'
        'from operations.topdown_fullscan_adapter_v1 import install as _topdown_v2_install\n'
        '_topdown_v2_install(OPERATIONS, globals())\n'
    )
    if TOPDOWN_V2_MARK in source:
        expected='from operations.topdown_fullscan_adapter_v1 import install as _topdown_v2_install\n'
        if source.count(expected) != 1:
            raise RuntimeError('TOPDOWN_V2 existing hook import mismatch')
        return source

    # Existing deployed app already contains the US_PRE_NXT hook. Place the
    # new adapter immediately after it so OPERATIONS is already constructed.
    anchor='_us_pre_nxt_sync_install(_operations_engine)\n'
    if source.count(anchor) != 1:
        raise RuntimeError('TOPDOWN_V2 US_PRE_NXT anchor mismatch')
    return source.replace(anchor, anchor+hook, 1)


def _install_sync_hook(source: str) -> str:
    source=_install_ls_auth_hook(source)
    source=_install_ls_token_refresh_hook(source)
    source=_install_nxt_r8_hook(source)
    if SYNC_MARK not in source:
        anchor='OPERATIONS = _operations_attach(globals())\n'
        if source.count(anchor) != 1:
            raise RuntimeError('US_PRE_NXT_SYNC attach anchor mismatch')
        hook=(
            anchor+
            '# '+SYNC_MARK+'\n'
            'from operations.us_pre_nxt_sync import install as _us_pre_nxt_sync_install\n'
            'from operations import engine as _operations_engine\n'
            '_us_pre_nxt_sync_install(_operations_engine)\n'
        )
        source=source.replace(anchor, hook, 1)
    return _install_topdown_v2_hook(source)


def patch(path):
    p=Path(path); s=p.read_text(encoding='utf-8')

    if MARK in s:
        s=_install_sync_hook(s)
        compile(s,str(p),'exec')
        p.write_text(s,encoding='utf-8')
        return

    anchor='\nclass Handler(BaseHTTPRequestHandler):\n'
    if s.count(anchor)!=1:
        raise RuntimeError('Handler anchor mismatch')

    integration=(
        '\n# '+MARK+'\n'
        '# '+LS_AUTH_MARK+'\n'
        'from operations.ls_auth_recovery_r9 import install as _ls_auth_recovery_install\n'
        '_ls_auth_recovery_install(globals())\n'
        '# '+LS_TOKEN_MARK+'\n'
        'from operations.ls_token_refresh_r10 import install as _ls_token_refresh_install\n'
        '_ls_token_refresh_install(globals())\n'
        'from operations.runtime_hotfix_v10 import apply as _operations_runtime_hotfix_v10\n'
        '_operations_runtime_hotfix_v10()\n'
        '# '+NXT_R8_MARK+'\n'
        'from operations import engine as _operations_engine\n'
        'from operations.nxt_lane_repair_r8_3_1 import apply as _nxt_lane_repair_r8_apply\n'
        '_nxt_lane_repair_r8_apply(_operations_engine)\n'
        'from operations.integration import attach as _operations_attach\n'
        'OPERATIONS = _operations_attach(globals())\n'
        '# '+SYNC_MARK+'\n'
        'from operations.us_pre_nxt_sync import install as _us_pre_nxt_sync_install\n'
        'from operations import engine as _operations_engine\n'
        '_us_pre_nxt_sync_install(_operations_engine)\n'
        '# '+TOPDOWN_V2_MARK+'\n'
        'from operations.topdown_fullscan_adapter_v1 import install as _topdown_v2_install\n'
        '_topdown_v2_install(OPERATIONS, globals())\n'
    )
    s=s.replace(anchor,integration+anchor,1)

    anchor='    def do_GET(self):\n        path = urlparse(self.path).path\n'
    if s.count(anchor)!=1:
        raise RuntimeError('GET anchor mismatch')
    routes='        # OPERATIONS_PROJECTION_V1_ROUTES: same process, no collector mutation.\n        if path in {"/", "/operations"}:\n            return self._html(200, __import__(\'pathlib\').Path(\'/app/operations/dashboard.html\').read_text(encoding=\'utf-8\'))\n        if path == "/legacy":\n            return self._dashboard()\n        if path.startswith("/api/operations/"):\n            try:\n                status, payload = OPERATIONS.api(self.path)\n                return self._json(status, payload)\n            except Exception as exc:\n                return self._json(503, {"status":"PENDING", "error":type(exc).__name__})\n'
    s=s.replace(anchor,anchor+routes,1)

    anchor='    server = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)\n'
    if s.count(anchor)!=1:
        raise RuntimeError('Server anchor mismatch')
    s=s.replace(anchor,'    OPERATIONS.start()  # independent read-only scan loop\n'+anchor,1)

    compile(s,str(p),'exec')
    p.write_text(s,encoding='utf-8')


if __name__=='__main__':
    ops_root=Path(__file__).resolve().parent

    print("LS_AUTH_RECOVERY_R9_SELFTEST", _ls_auth_recovery_selftest())
    print("LS_TOKEN_REFRESH_R10_SELFTEST", _ls_token_refresh_selftest())

    selftest=_dashboard_composition_selftest()
    print("DASHBOARD_COMPOSITION_R4_SELFTEST", selftest)

    visibility_status=_candidate_visibility_patch_all(ops_root)
    print("CANDIDATE_VISIBILITY_R5", visibility_status)

    _limit_attack_patch_all(ops_root)

    dashboard_status=_compose_dashboard_file(ops_root / "dashboard.html")
    print("DASHBOARD_COMPOSITION_R4", dashboard_status)

    nxt_ui_status=_nxt_r8_patch_dashboard(ops_root / "dashboard.html")
    print("NXT_LANE_REPAIR_R8_3_1_UI", nxt_ui_status)
    print("NXT_LANE_REPAIR_R8_3_1_SELFTEST", _nxt_r8_selftest())
    # Run broker-independent evidence tests against the composed source.
    import unittest
    sys.path.insert(0,str(ops_root.parent))
    result=unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromName("operations.test_candidate_integrity"))
    if not result.wasSuccessful():raise RuntimeError("NXT_EVIDENCE_CONTRACT_TEST_FAILED")

    resource_status=_runtime_resource_guard_patch_all(Path("/app"))
    print("RUNTIME_RESOURCE_GUARD_R2", resource_status)

    patch(sys.argv[1])

    # R11: read-path memory guard (5s response cache, copy-free live overlay).
    print("RUNTIME_SLIM_R11", _runtime_slim_apply(sys.argv[1]))
    print("RUNTIME_SLIM_R11_SELFTEST", _runtime_slim_selftest(sys.argv[1]))

    # R12: 512MB memory guard (trim arenas + controlled recycle) and volume bridge memory cap.
    print("RUNTIME_MEMGUARD_R12", _memguard_apply(sys.argv[1]))
    print("RUNTIME_MEMGUARD_R12_SELFTEST", _memguard_selftest(sys.argv[1]))
    result=unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromName("operations.test_memguard_r13"))
    if not result.wasSuccessful():raise RuntimeError("RUNTIME_MEMGUARD_R13_TEST_FAILED")
    volume_bridge_path = str(ops_root.parent / "거래량가속_완만상승_LS브리지_V2.py")
    print("VOLUME_BRIDGE_MEMCAP_R12", _volume_memcap_apply(volume_bridge_path))
    print("VOLUME_BRIDGE_MEMCAP_R12_SELFTEST", _volume_memcap_selftest(volume_bridge_path))

    # R11: exchange-holiday routing for market_session_now() in the engine module.
    engine_path=sys.argv[2] if len(sys.argv) > 2 else str(ops_root.parent / '오백종목_섹터에너지_알파하이킨아시_통합_V1_0.py')
    print("KRX_SESSION_CALENDAR_R11", _krx_session_calendar_apply(engine_path))
    print("KRX_SESSION_CALENDAR_R11_SELFTEST", _krx_session_calendar_selftest(engine_path))

    # Additive LS full-market feed: no new server or broker credentials.
    from operations.ls_fullmarket_feed_v1 import inject_main as _inject_ls_fullmarket_main
    print("LS_FULLMARKET_FEED_V1_HOOK", _inject_ls_fullmarket_main(sys.argv[1]))
    result=unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromName("operations.test_ls_fullmarket_feed_v1"))
    if not result.wasSuccessful():raise RuntimeError("LS_FULLMARKET_FEED_TEST_FAILED")

    result=unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromName("operations.test_ls_token_refresh_r10"))
    if not result.wasSuccessful():raise RuntimeError("LS_TOKEN_REFRESH_R10_TEST_FAILED")

    result=unittest.TextTestRunner(verbosity=1).run(unittest.defaultTestLoader.loadTestsFromName("operations.test_history_repair_partial_r11"))
    if not result.wasSuccessful():raise RuntimeError("HISTORY_REPAIR_PARTIAL_R11_TEST_FAILED")
