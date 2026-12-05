"""Original accepted expiry versus indexed request lookups and in-statement TIDs."""
import ast
from dataclasses import replace
import os
import subprocess
import unittest
import uuid

from psycopg.conninfo import conninfo_to_dict
from userid_product.storage import Database,Repository
from userid_product.storage import repository as module
from userid_product.storage.protocol import FIVE,StorageLimits
from .userid_runtime_fixtures import CODE
from .userid_storage_fixtures import T,batch,hit


class ExpiryLookupParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        value=os.environ.get('P24_USERID_TEST_DSN')
        if not value:raise RuntimeError('P24_USERID_TEST_DSN_REQUIRED_NO_SKIP')
        cls.connection=conninfo_to_dict(value)
        if not cls.connection['dbname'].startswith('p24_userid_test_'):raise RuntimeError('ISOLATED_DATABASE_REQUIRED')
        db=cls.open(bootstrap=True);db.migrate();db.close()
        original=subprocess.check_output(['git','-C',str(CODE),'show',
            'd1ddd6d4f31b5d2be193915cb79880d2f744d84a:userid_product/storage/repository.py'],text=True)
        tree=ast.parse(original)
        method=next(n for c in tree.body if isinstance(c,ast.ClassDef) and c.name=='Repository'
                    for n in c.body if isinstance(n,ast.FunctionDef) and n.name=='_expire')
        env=dict(module.__dict__)
        exec(compile(ast.Module(body=[method],type_ignores=[]),'accepted-d1ddd6d-expiry','exec'),env)
        cls.Legacy=type('AcceptedExpiry',(Repository,),dict(_expire=env['_expire']))

    @classmethod
    def open(cls,**kw):return Database(cls.connection,expected_database=cls.connection['dbname'],instance_id='wp02-native-test',**kw)

    def test_partial_batches_pending_conflict_and_late_completion_match_original(self):
        db=self.open();self.addCleanup(db.close)
        limits=replace(StorageLimits(),expiry_batch=3)
        old=self.Legacy(db,limits=limits);new=Repository(db,limits=limits)
        prefix='p24:expiry:'+uuid.uuid4().hex
        scopes=[prefix+':old',prefix+':new']
        for repo,scope in zip((old,new),scopes):repo.create_source(scope,str(T))
        def records(scope):
            rows=db.conn.execute("""SELECT r.request_id,r.revision,r.lifecycle,r.state IS NULL AS state_cleared,
                r.first_window_ns,r.deadline_ns,r.logical_window_ns,b.body->>'state' AS behavior_state,
                b.body->'quality' AS quality FROM userid.requests r JOIN userid.behaviors b USING(source_scope,behavior_key)
                WHERE r.source_scope=%s ORDER BY r.request_id""",(scope,)).fetchall()
            return rows
        initial=[hit(rid=n,doc='complete-'+str(n)) for n in range(1,5)]
        initial += [hit(rid=n,doc='pending-'+str(n),path='DBPath.Helper',message='helper') for n in range(5,9)]
        initial += [hit(rid=9,doc='conflict-a'),hit(rid=9,doc='conflict-b',path='Services.v1/PowerBills')]
        for index in range(10):
            rows=initial if index==0 else [hit(rid=5,doc='late-completion',start=T+5*FIVE)] if index==5 else []
            receipts=[]
            for repo,scope in zip((old,new),scopes):
                certificate,extracted=batch(scope,rows,start=T+index*FIVE)
                receipts.append(repo.publish(certificate,extracted,expected_publication_epoch=index))
            for key in ('sealed_requests','expired_requests','changed_behaviors','late_requests'):
                self.assertEqual(receipts[0][key],receipts[1][key],(index,key))
            self.assertEqual(records(scopes[0]),records(scopes[1]),index)
            self.assertEqual(db.conn.execute('SELECT count(*) AS n FROM userid.requests WHERE source_scope=ANY(%s)',(scopes,)).fetchone()['n'],18)
        final=records(scopes[1])
        self.assertTrue(all(r['lifecycle']!='OPEN' for r in final))
        self.assertTrue(all(r['state_cleared'] for r in final))
        self.assertEqual([r['behavior_state'] for r in final if r['request_id']==f'{5:032x}'],['COMPLETE'])
