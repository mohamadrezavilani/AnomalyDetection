import json
from pathlib import Path
import tempfile
import unittest
from tools import inspect_userid_live as tool


class LiveInspection(unittest.TestCase):
    def test_expiry_phases_are_separate_and_parameter_values_are_not_returned(self):
        pairs=[("SELECT r.request_id FROM userid.requests r JOIN LATERAL(SELECT 1 FROM userid.behaviors b WHERE b.body->>'state'<>'PENDING') b ON true",'SELECT_EXPIRY_TARGETS'),
            ("UPDATE userid.requests SET state=NULL,lifecycle='SEALED' WHERE request_id=ANY('private-value')",'SEAL_EXPIRY_BATCH'),
            ('SELECT r.*,b.body FROM userid.requests r WHERE deadline_ns<=123','READ_REMAINING_EXPIRED_REQUESTS')]
        for query,wanted in pairs:self.assertEqual(tool.operation(query),wanted)

    def test_append_only_log_exports_only_exception_labels_and_code_locations(self):
        with tempfile.TemporaryDirectory() as name:
            path=Path(name)/'ingest.log'
            item=dict(status='INGEST_DIAGNOSTIC_EXCEPTION',secret='private-secret',details=dict(error_type='QueryCanceled',
                sqlstate='57014',message='password=private-value',frames=[dict(file='repository.py',function='_expire',line=42,locals='private-id')]))
            path.write_text('private-raw-log\n'+json.dumps(item)+'\n')
            result=tool.log_tail(path)
            self.assertEqual(result,[dict(status='INGEST_DIAGNOSTIC_EXCEPTION',error_type='QueryCanceled',sqlstate='57014',
                frames=[dict(file='repository.py',function='_expire',line=42)])])
            self.assertNotIn('private',json.dumps(result))

    def test_live_query_values_and_client_ports_do_not_leave_the_probe(self):
        class Fake:
            def execute(self,*a):return self
            def fetchall(self):return [dict(pid=44,state='active',wait_event_type='IO',wait_event='DataFileRead',
                client_port=55555,query_seconds=3.0,transaction_seconds=9.0,blocking_pids=[],
                query="UPDATE userid.requests SET state=NULL,lifecycle='SEALED' WHERE request_id=ANY('private-value')")]
        result=tool.activity(Fake(),{55555})
        self.assertTrue(result[0]['ingest_connection']);self.assertEqual(result[0]['operation'],'SEAL_EXPIRY_BATCH')
        self.assertNotIn('55555',json.dumps(result));self.assertNotIn('private',json.dumps(result))

    def test_exception_messages_are_never_exported(self):
        self.assertEqual(tool.failure(RuntimeError('private-password')),dict(error_type='RuntimeError'))
