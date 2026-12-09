import json, sqlite3, tempfile, threading, unittest
from datetime import datetime
from pathlib import Path
from urllib.error import HTTPError
from unittest.mock import patch
from operations.nxt_minute_bridge import SCHEMA, fetch, make_server, shadow_batch, KST
from operations.test_broker_minute_consumer import LSVolumeDirectionBridge,_Series,MinuteBar

T='0123456789abcdef'*4
ASOF=datetime(2026,12,9,18,32,12,tzinfo=KST)

class Bridge(unittest.TestCase):
    def setUp(self):
        home=tempfile.TemporaryDirectory()
        self.addCleanup(home.cleanup)
        self.root=Path(home.name)
        self.db=self.root/'original.db'
        self.manifest=self.root/'manifest.json'
        self.codes=[f'{i:06}' for i in range(1,445)]
        self.manifest.write_text(json.dumps({'venue':'NX','asof':ASOF.isoformat(),'codes':self.codes}))
        distribution=[59,53,41,33,32,21,21,17,15,51]
        sizes=[i for i,n in enumerate(distribution,1) for _ in range(n)]
        with sqlite3.connect(self.db) as c:
            c.execute(SCHEMA)
            for code,size in zip(self.codes,sizes):
                for i in range(size):
                    c.execute('INSERT INTO validation_bars VALUES(?,?,?,?,?,?,?,?,?,?)',
                              ('KIS','NX','20261209',code,f'18{i+22:02}00',500,520,490,510,100))
            for venue,day,m in [('J','20261209','182200'),('NX','20261208','182200'),('NX','20261209','183200')]:
                c.execute('INSERT INTO validation_bars VALUES(?,?,?,?,?,?,?,?,?,?)',
                          ('KIS',venue,day,'000444',m,500,520,490,510,100))
        server=make_server(('127.0.0.1',0),self.db,self.manifest,T,clock=lambda: ASOF)
        th=threading.Thread(target=server.serve_forever,kwargs={'poll_interval':.02},daemon=True)
        th.start()
        self.addCleanup(server.server_close);self.addCleanup(th.join,2);self.addCleanup(server.shutdown)
        self.host=f'127.0.0.1:{server.server_port}'
    def request(self,token=T,last='183100'):
        return fetch(self.host,token,'20261209','182200',last,ASOF,test_loopback=True)
    def test_exact_pipeline_at_observed_scale(self):
        p=self.request()
        self.assertEqual(len(p['rows']),1634)
        self.assertEqual(len({r[0] for r in p['rows']}),343)
        self.assertFalse(any(r[0]=='000444' for r in p['rows']))
        with patch.dict('os.environ',{'RESULT_DIR':str(self.root),'VOLUME_DIRECTION_HISTORY_PATH':str(self.root/'h'),'VOLUME_DIRECTION_STATE_PATH':str(self.root/'s')}):
            shadow=LSVolumeDirectionBridge()
        result=shadow_batch(p,self.root/'shadow.db',shadow,_Series,MinuteBar,ASOF,length=10)
        self.assertEqual(result['disk_rows'],1634)
        self.assertEqual(result['states'],{'SHADOW_EVALUATED':51,'MISSING_COMPLETED_MINUTES':393})
        self.assertFalse(result['entry_eligible'])
    def test_reject_wrong_credentials(self):
        with self.assertRaises(HTTPError) as e:self.request('f'*64)
        self.assertEqual(e.exception.code,401)
    def test_not_closed(self):
        with self.assertRaisesRegex(ValueError,'NOT_CLOSED'):self.request(last='183200')
    def test_never_send_to_public_url(self):
        with self.assertRaisesRegex(ValueError,'INTERNAL_HOSTNAME'):fetch('foo.onrender.com:18339',T,'20261209','182200','183100',ASOF)
    def test_reject_public_port(self):
        with self.assertRaisesRegex(ValueError,'PRIVATE_PORT'):fetch('foo-private:10000',T,'20261209','182200','183100',ASOF)
    def test_manifest_venue_checked(self):
        self.manifest.write_text(json.dumps({'venue':'J','asof':ASOF.isoformat(),'codes':self.codes}))
        with self.assertRaises(HTTPError) as e:self.request()
        self.assertEqual(e.exception.code,503)
    def test_missing_original_not_created(self):
        self.db.unlink()
        with self.assertRaises(HTTPError) as e:self.request()
        self.assertEqual(e.exception.code,503)
        self.assertFalse(self.db.exists())
if __name__=='__main__':
    unittest.main()
