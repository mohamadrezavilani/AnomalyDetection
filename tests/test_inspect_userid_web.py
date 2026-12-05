"""Read-only diagnostic boundaries; arbitrary logs and plans never escape."""
import tempfile
from pathlib import Path
import unittest
from tools.inspect_userid_web import trace_labels,reduced_plan,phase,failure


class WebInspection(unittest.TestCase):
    def test_trace_exports_only_allowlisted_labels(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/'web.log'
            p.write_text('secret=never-export web ref=ab0a394d endpoint=behaviors code=READ_TIMEOUT sqlstate=57014 phase=key_search elapsed_ms=3000 password=hidden\nref=ffffffff endpoint=private\n')
            value=trace_labels(p,'ab0a394d')
            self.assertEqual(value,{'status':'FOUND','labels':[dict(endpoint='behaviors',code='READ_TIMEOUT',sqlstate='57014',phase='key_search',elapsed_ms='3000')]})

    def test_missing_trace_is_not_a_query_diagnosis(self):
        with tempfile.TemporaryDirectory() as d:
            self.assertEqual(trace_labels(Path(d)/'absent','ab0a394d')['status'],'LOG_NOT_FOUND')

    def test_plan_never_exports_predicates_or_sql_literals(self):
        plan={'Execution Time':2,'Plan':{'Node Type':'Index Scan','Index Name':'synthetic',
              'Filter':'private-user-value','Actual Rows':3,'Shared Hit Blocks':7}}
        self.assertEqual(reduced_plan(plan)['nodes'],[{'Node Type':'Index Scan','Index Name':'synthetic','Actual Rows':3,'Shared Hit Blocks':7}])

    def test_phase_and_error_do_not_export_arbitrary_exception_text(self):
        self.assertEqual(phase('SELECT key FROM userid.requests r JOIN userid.behaviors b USING(source_scope,behavior_key)'),'key_search')
        self.assertEqual(failure(ValueError('password=private')),{'error_type':'ValueError'})
