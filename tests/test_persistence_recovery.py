import json
from pathlib import Path
import tempfile
import unittest
from tools import repair_userid_persistence as tool


class PersistenceRecovery(unittest.TestCase):
    def test_only_bounded_progress_counts_are_exported(self):
        with tempfile.TemporaryDirectory() as name:
            path=Path(name)/'log'
            value=dict(status='PERSIST_WRITE_PROGRESS',total=1300,completed_in_transaction=512,committed=False,request_id='private-id')
            path.write_text(json.dumps(value)+'\n'+json.dumps(dict(value,committed='private-secret'))+'\n')
            self.assertEqual(tool.latest_phase(path),dict(total=1300,completed_in_transaction=512,committed=False))
            self.assertNotIn('private',json.dumps(tool.latest_phase(path)))

    def test_modified_base_operator_is_refused(self):
        with tempfile.TemporaryDirectory() as name:
            path=Path(name)/'operator.py';path.write_text('private-untrusted-content')
            with self.assertRaisesRegex(ValueError,'PINNED_INGEST_UPGRADER_REQUIRED'):tool.load(path)
