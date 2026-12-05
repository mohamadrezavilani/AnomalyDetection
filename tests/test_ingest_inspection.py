"""Read-only inspection redaction and bounded log parsing."""
import csv
import io
import json
import unittest

from tools import inspect_userid_ingest as tool


class IngestInspection(unittest.TestCase):
    def test_text_log_matches_backend_and_redacts_multiline_queries(self):
        log='\n'.join([
            '2026-12-05 09:00:00.001 UTC [13] p24_userid_test_inspect ERROR: canceling statement due to statement timeout',
            '2026-12-05 09:00:00.002 UTC [14] otherdb ERROR: unrelated private failure',
            '2026-12-05 09:00:00.003 UTC [13] p24_userid_test_inspect STATEMENT: WITH due AS(SELECT * FROM userid.requests)',
            " UPDATE userid.requests SET state=NULL WHERE request_id='private-request-sentinel'",
            '2026-12-05 09:00:00.004 UTC [14] otherdb STATEMENT: SELECT private-secret-sentinel'])
        result=tool.log_labels(log,'stderr','p24_userid_test_inspect')
        self.assertEqual(len(result),1)
        self.assertEqual(result[0],dict(time='2026-12-05 09:00:00.001 UTC',backend_pid=13,
            cause='STATEMENT_TIMEOUT',operation='SEAL_COMPLETE_REQUESTS',database_attribution_proved=True))
        self.assertNotIn('private',json.dumps(result))

    def test_log_without_database_prefix_does_not_claim_attribution(self):
        log='\n'.join(['2026-12-05 09:00:00 [13] ERROR: canceling statement due to user request',
            '2026-12-05 09:00:00 [13] STATEMENT: DELETE FROM userid.source_documents WHERE private = 1'])
        result=tool.log_labels(log,'stderr','p24_userid_test_inspect')
        self.assertEqual(result[0]['cause'],'CANCEL_REQUEST')
        self.assertFalse(result[0]['database_attribution_proved'])

    def test_json_log_rejects_other_databases_and_inspector_statements(self):
        row=dict(dbname='p24_userid_test_inspect',pid=13,timestamp='2026-12-05 09:00:00.001+03:30',
            state_code='57014',message='private arbitrary message',statement='INSERT INTO userid.windows VALUES(private-identifier)')
        rows=[row,dict(row,dbname='other'),dict(row,statement='EXPLAIN (ANALYZE FALSE) DELETE FROM userid.source_documents')]
        result=tool.log_labels('\n'.join(json.dumps(r) for r in rows),'jsonlog','p24_userid_test_inspect')
        self.assertEqual(len(result),1)
        self.assertTrue(result[0]['database_attribution_proved'])
        self.assertEqual(result[0]['cause'],'CANCELLATION_REASON_NOT_IDENTIFIED')
        self.assertEqual(result[0]['time'],row['timestamp'])
        self.assertNotIn('private',json.dumps(result))

    def test_csv_log_keeps_only_allowlisted_labels(self):
        row=['']*26
        row[0]='2026-12-05 09:00:00.001 UTC';row[2]='p24_userid_test_inspect';row[3]='13'
        row[12]='57014';row[13]='canceling statement due to statement timeout'
        row[19]="DELETE FROM userid.request_fragments\nWHERE request_id='private-id'"
        stream=io.StringIO();csv.writer(stream).writerow(row)
        result=tool.log_labels(stream.getvalue(),'csvlog',row[2])
        self.assertEqual(result[0]['operation'],'PURGE_REQUEST_FRAGMENTS')
        self.assertNotIn('private-id',json.dumps(result))

    def test_plan_redaction_drops_values_conditions_and_output_columns(self):
        node={'Node Type':'Index Scan','Relation Name':'requests','Index Name':'userid_requests_due',
            'Plan Rows':50,'Total Cost':100.,'Filter':"request_id='private-id'",'Output':['private-value'],
            'Index Cond':"source_scope='private-scope'",'Plans':[{'Node Type':'Seq Scan','Filter':'private'}]}
        result=tool.reduced_plan(node)
        self.assertNotIn('private',json.dumps(result))
        self.assertEqual(result['Plans'],[{'Node Type':'Seq Scan'}])
        many=dict(node,Plans=[node]*100)
        self.assertLessEqual(len(tool.reduced_plan(many)['Plans']),39)

    def test_error_output_does_not_contain_server_message_or_sql(self):
        error=RuntimeError('password=private-sentinel SELECT secret')
        self.assertEqual(tool.failure(error),dict(error_type='RuntimeError'))
        self.assertEqual(tool.failure(ValueError('READ_ONLY_SESSION_REQUIRED'))['code'],'READ_ONLY_SESSION_REQUIRED')

    def test_log_results_are_bounded_and_explain_is_never_an_ingest_execution(self):
        row=dict(dbname='test',state_code='57014',message='timeout private',statement='UPDATE userid.sources SET next_ns=1',pid=1)
        result=tool.log_labels('\n'.join(json.dumps(row) for _ in range(100)),'jsonlog','test')
        self.assertEqual(len(result),12)
        self.assertEqual(tool.operation('EXPLAIN SELECT * FROM userid.requests'),'INSPECTION_PLAN_ONLY')
