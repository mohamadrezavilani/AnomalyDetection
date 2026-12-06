"""Atomic publication with bounded expiry writes and unchanged selection."""
from unittest.mock import patch
import unittest
from userid_product.storage import repository as module
from userid_product.storage.protocol import FIVE
from .userid_web_fixtures import WebFixture
from .userid_storage_fixtures import T,batch


class BoundedExpiryWrites(WebFixture,unittest.TestCase):
    def initial(self):
        rows=self.rows(1300,start=T)
        self.publish(rows,start=T)
        for i in range(1,5):self.publish([],start=T+i*FIVE)
        return rows

    def rows_state(self):
        return self.db.conn.execute('SELECT request_id,revision,lifecycle,state_hash FROM userid.requests WHERE source_scope=%s ORDER BY request_id',(self.scope,)).fetchall()

    def test_large_expiry_uses_bounded_updates_and_never_touches_another_source(self):
        rows=self.initial();other=self.scope+':control';self.repo.create_source(other,str(T))
        certificate,extracted=batch(other,rows,start=T)
        self.repo.publish(certificate,extracted,expected_publication_epoch=0)
        execute=self.db.conn.execute;chunks=[]
        def measured(query,args=(),**kwargs):
            if query==module.EXPIRY_UPDATE:chunks.append(len(args[1]))
            return execute(query,args,**kwargs)
        with patch.object(self.db.conn,'execute',side_effect=measured):
            result=self.publish([],start=T+5*FIVE)
        self.assertEqual(chunks,[512,512,276])
        self.assertEqual(result['sealed_requests'],1300)
        self.assertTrue(all(r['lifecycle']=='SEALED' for r in self.rows_state()))
        self.assertEqual(self.db.conn.execute("SELECT count(*) AS n FROM userid.requests WHERE source_scope=%s AND lifecycle='OPEN'",(other,)).fetchone()['n'],1300)

    def test_error_after_first_real_update_rolls_back_the_whole_publication(self):
        self.initial();before=self.rows_state();source=self.repo.source_status(self.scope)
        execute=self.db.conn.execute;calls=[]
        def interrupted(query,args=(),**kwargs):
            result=execute(query,args,**kwargs)
            if query==module.EXPIRY_UPDATE:
                calls.append(len(args[1]));raise RuntimeError('SYNTHETIC_FAILURE_AFTER_EXPIRY_WRITE')
            return result
        with patch.object(self.db.conn,'execute',side_effect=interrupted),self.assertRaisesRegex(RuntimeError,'SYNTHETIC'):
            self.publish([],start=T+5*FIVE)
        self.assertEqual(calls,[512]);self.assertEqual(self.rows_state(),before)
        self.assertEqual(self.repo.source_status(self.scope),source)
        self.assertEqual(self.publish([],start=T+5*FIVE)['sealed_requests'],1300)

