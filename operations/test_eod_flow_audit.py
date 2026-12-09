"""Regression checks for the staged EOD and read-only flow bridge."""
import os
import unittest
from datetime import datetime
from unittest.mock import patch

from .engine import KST
from .history_repair import KRXHistoryRepair
from .flow_evidence import install_flow_readout

class EODFlowAuditTests(unittest.TestCase):
    def test_early_window_opt_in_only(self):
        t=lambda h,m:datetime(2026,12,9,h,m,tzinfo=KST)
        with patch.dict(os.environ,{'KRX_DAILY_EARLY_EOD_ENABLED':'false'}):
            self.assertFalse(KRXHistoryRepair.allowed(t(15,45)))
        with patch.dict(os.environ,{'KRX_DAILY_EARLY_EOD_ENABLED':'true'}):
            self.assertFalse(KRXHistoryRepair.allowed(t(15,30)))
            self.assertTrue(KRXHistoryRepair.allowed(t(15,45)))
            self.assertFalse(KRXHistoryRepair.allowed(t(10,0)))
            self.assertTrue(KRXHistoryRepair.allowed(t(21,0)))

    def test_market_flow_provider_keeps_venue_and_no_buy(self):
        current=datetime(2026,12,9,17,0,tzinfo=KST)
        class Ops:
            kis='https://test.invalid'
            def __init__(self): self.providers={};self.calls=0
            def api(self,path): return 404,{}
            def fetch(self,url):
                self.calls+=1
                return {'latest':{
                    'KRX:KOSPI':{'venue':'KRX','market':'KOSPI',
                        'source_time':current.isoformat(),
                        'source_investor':'KIS_FHPTJ04030000',
                        'foreign_net_amt':0,
                        'source_program':'KIS_FHPPG04600101_KRX',
                        'program_net_amt':15},
                    'NXT:KOSPI':{'venue':'NXT','market':'KOSPI',
                        'source_time':current.isoformat(),
                        'source_investor':'UNAVAILABLE_NXT_MARKET_INVESTOR',
                        'source_program':'KIS_FHPPG04600101_NXT',
                        'program_net_amt':9}}}
        ops=Ops()
        install_flow_readout(ops,{})
        krx=ops.providers['flow_context']('KRX',current)
        nxt=ops.providers['flow_context']('NXT',current)
        self.assertEqual(ops.calls,1)
        self.assertEqual(krx['kis_market_rows'][0]['foreign_net_amt'],0)
        self.assertIsNone(nxt['kis_market_rows'][0]['foreign_net_amt'])
        self.assertEqual(nxt['kis_market_rows'][0]['program_net_amt'],9)
        self.assertFalse(krx['entry_eligible'])
        self.assertFalse(nxt['entry_eligible'])

if __name__=='__main__': unittest.main()
