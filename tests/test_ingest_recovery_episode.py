import json
from pathlib import Path
import tempfile
import unittest
from tools import recover_userid_ingest as tool


class RecoveryEpisode(unittest.TestCase):
    def test_exactly_one_extra_attempt_preserves_old_queue_and_other_jobs(self):
        value=dict(jobs=[dict(start_ns='600000000000',attempts=3,fresh=True),
                         dict(start_ns='300000000000',attempts=0,fresh=False)])
        original=json.dumps(value)
        changed=tool.extra_attempt(value,'600000000000')
        self.assertEqual(value['jobs'][0]['attempts'],3)
        self.assertEqual(json.dumps(value),original)
        self.assertEqual(changed['jobs'][0],dict(value['jobs'][0],attempts=2))
        self.assertEqual(changed['jobs'][1],value['jobs'][1])
        self.assertEqual(changed['manual_retry_allowance'],1)
        self.assertEqual(changed['manual_retry_previous_attempts'],3)

    def test_already_committed_job_needs_no_allowance_and_ahead_is_refused(self):
        value=dict(jobs=[dict(start_ns='600000000000',attempts=3,fresh=True)])
        self.assertEqual(tool.extra_attempt(value,'900000000000'),value)
        for frontier in ('300000000000',):
            with self.assertRaisesRegex(ValueError,'FRONTIER'):tool.extra_attempt(value,frontier)
        value['jobs'][0]['attempts']=2
        with self.assertRaisesRegex(ValueError,'EXHAUSTED'):tool.extra_attempt(value,'600000000000')

    def test_exception_details_keep_type_locations_and_not_private_message(self):
        try:raise PermissionError(13,'password=private-sentinel','private-sentinel.json')
        except PermissionError as exc:value=tool.exception_details(exc)
        self.assertEqual(value['error_type'],'PermissionError');self.assertEqual(value['errno'],13)
        self.assertTrue(value['frames']);self.assertNotIn('private-sentinel',json.dumps(value))
        self.assertNotIn('PRIVATE_SENTINEL',json.dumps(tool.exception_details(ValueError('PRIVATE_SENTINEL'))))

    def test_log_observer_reads_only_matching_diagnostics(self):
        with tempfile.TemporaryDirectory() as name:
            path=Path(name)/'ingest.log'
            path.write_text('\n'.join([json.dumps(dict(status='ERROR',code='private-sentinel')),
                json.dumps(dict(status='INGEST_DIAGNOSTIC_READY',recovery_id='another')),
                json.dumps(dict(status='INGEST_DIAGNOSTIC_READY',recovery_id='episode'))]))
            result=tool.diagnostics(path,'episode')
        self.assertEqual(result,[dict(status='INGEST_DIAGNOSTIC_READY',recovery_id='episode')])

