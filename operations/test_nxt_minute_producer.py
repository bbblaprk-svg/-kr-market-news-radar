import asyncio, sqlite3, tempfile, unittest
from datetime import datetime
from pathlib import Path
from operations.nxt_minute_producer import collect, KST

D='20261209'
ASOF=datetime(2026,12,9,18,33,tzinfo=KST)
CODES=['000001','000002','000003']
def row(t='183100',v=10):
    return {'stck_bsop_date':D,'stck_cntg_hour':t,'stck_oprc':'100','stck_hgpr':'110','stck_lwpr':'90','stck_prpr':'102','cntg_vol':str(v)}

class Producer(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.home=tempfile.TemporaryDirectory()
        self.addCleanup(self.home.cleanup)
        self.db=Path(self.home.name)/'mins.db'
        self.calls=[]
    async def noop_sleep(self,_): pass
    async def source(self,method,path,*,tr_id,params):
        self.assertEqual((method,tr_id,params['FID_COND_MRKT_DIV_CODE']),('GET','FHKST03010230','NX'))
        code=params['FID_INPUT_ISCD']; self.calls.append(code)
        return {'rt_cd':'0','output2':{'000001':[row(),row('183000'),row('183200')],'000002':[],'000003':[row()]}[code]}
    async def run_some(self,request=None,*args,**kwargs):
        return await collect(request or self.source,self.db,list(CODES),D,*(args or ('183000','183100')),clock=lambda:ASOF,sleep=self.noop_sleep,**kwargs)
    async def test_restart_skips_already_archived(self):
        x=await self.run_some(budget=1)
        self.assertEqual(x['states'],{'COMPLETE':1})
        self.assertEqual(x['not_attempted'],2)
        y=await self.run_some()
        self.assertEqual(y['states'],{'COMPLETE':1,'EMPTY':1,'PARTIAL':1})
        self.assertEqual(self.calls,CODES)
        with sqlite3.connect(self.db) as c:
            self.assertEqual(c.execute('select count(*) from validation_bars').fetchone()[0],3)
    async def test_revisions_never_overwrite(self):
        await self.run_some(budget=1)
        async def rev(*a,**k): return {'rt_cd':'0','output2':[row(v=99)]}
        info=await self.run_some(rev,'183100','183100',budget=1)
        self.assertEqual(info['states'],{'UNVERIFIED':1})
        with sqlite3.connect(self.db) as c:
            self.assertEqual(c.execute("select volume from validation_bars where code='000001' and minute='183100'").fetchone(),(10,))
    async def test_failed_request_not_empty(self):
        async def fail(*a,**k): raise TimeoutError
        info=await self.run_some(fail)
        self.assertEqual(info['states'],{'UNVERIFIED':3})
    async def test_future_closed_bar_refused(self):
        with self.assertRaisesRegex(ValueError,'NOT_CLOSED'): await self.run_some(None,'183200','183300')
