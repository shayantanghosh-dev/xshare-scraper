import unittest
from types import SimpleNamespace
from utils.sync import sync_records

class Fake:
    def __init__(self): self.rows = {'https://a.test': {'url':'https://a.test'}, 'https://old.test': {'url':'https://old.test'}}
    def table(self, name): return self
    def select(self, key): self.mode='select'; return self
    def in_(self, key, values): self.values=values; return self
    def upsert(self, rows, on_conflict): self.mode='upsert'; self.pending=rows; return self
    def execute(self):
        if self.mode=='select': return SimpleNamespace(data=[self.rows[v] for v in self.values if v in self.rows])
        for row in self.pending: self.rows[row['url']]=row
        return SimpleNamespace(data=self.pending)

class SyncTests(unittest.TestCase):
    def test_dedupe_update_and_retain(self):
        db=Fake()
        result=sync_records(db,'jobs',[{'url':'https://a.test','title':'updated'},{'url':'https://b.test'},{'url':'https://b.test'},{'url':'javascript:bad'}])
        self.assertEqual(result,(1,1,0)); self.assertIn('https://old.test',db.rows); self.assertEqual(db.rows['https://a.test']['title'],'updated')
    def test_empty(self): self.assertEqual(sync_records(Fake(),'jobs',[]),(0,0,0))
    def test_failure_propagates(self):
        db=Fake(); db.execute=lambda: (_ for _ in ()).throw(RuntimeError('failed'))
        with self.assertRaises(RuntimeError): sync_records(db,'jobs',[{'url':'https://a.test'}])
