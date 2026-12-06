import unittest
from tools import upgrade_userid_ingest as tool


class IndexGuard(unittest.TestCase):
    def row(self):
        return dict(indisvalid=True,indisready=True,indislive=True,indisunique=False,indisprimary=False,
            target=True,indnkeyatts=2,indnatts=2,amname='btree',
            predicate="((body ->> 'state'::text) <> 'PENDING'::text)",
            definition='CREATE INDEX '+tool.INDEX+' ON userid.behaviors USING btree (source_scope, behavior_key) WHERE anything')

    def connection(self,row):
        class Fake:
            def execute(self,*args):return self
            def fetchone(self):return row
        return Fake()

    def test_exact_ready_or_invalid_definition_is_recognized(self):
        row=self.row();self.assertEqual(tool.index_state(self.connection(row)),dict(valid=True,ready=True))
        row.update(indisvalid=False,indisready=False)
        self.assertEqual(tool.index_state(self.connection(row)),dict(valid=False,ready=False))

    def test_unrelated_or_unique_index_is_not_rebuilt(self):
        for change in (dict(target=False),dict(indisunique=True),dict(amname='hash'),dict(predicate="body->>'state'='PENDING'")):
            with self.assertRaisesRegex(ValueError,'DEFINITION_MISMATCH'):
                tool.index_state(self.connection(dict(self.row(),**change)))

    def test_error_reports_never_return_server_messages(self):
        self.assertEqual(tool.failure(RuntimeError('password=private-sentinel')),dict(error_type='RuntimeError'))
        self.assertEqual(tool.failure(ValueError('EXPIRY_INDEX_NOT_READY'))['code'],'EXPIRY_INDEX_NOT_READY')

