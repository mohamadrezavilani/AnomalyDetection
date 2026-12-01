"""Manifest boundaries and unambiguous statistics for offline qualification."""
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from tools.qualify_userid_concurrent import plan,percentile


class QualificationInputs(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory();self.addCleanup(self.temp.cleanup)
        self.folder=Path(self.temp.name);self.capture=self.folder/'first.json';self.capture.write_text('{}')
        self.row=dict(file='first.json',window_start='2026-11-28T09:50:00Z',window_end='2026-11-28T09:55:00Z',complete=True,count=0)
        self.manifest=self.folder/'manifest.json'
    def save(self,rows):
        self.manifest.write_text(json.dumps(dict(windows=rows)));return self.manifest
    def test_complete_plan_keeps_exact_file_hash_and_rejects_a_gap(self):
        rows=plan(self.save([self.row]))
        self.assertEqual(rows[0]['sha256'],hashlib.sha256(self.capture.read_bytes()).hexdigest())
        nextrow={**self.row,'window_start':'2026-11-28T10:00:00Z','window_end':'2026-11-28T10:05:00Z'}
        with self.assertRaisesRegex(ValueError,'CONTIGUOUS_COMPLETE'):plan(self.save([self.row,nextrow]))
    def test_partial_manifest_and_boolean_counts_are_rejected(self):
        for updates in ({'complete':False},{'count':True},{'count':-1}):
            with self.subTest(updates=updates),self.assertRaisesRegex(ValueError,'CONTIGUOUS_COMPLETE'):
                plan(self.save([{**self.row,**updates}]))
    def test_capture_path_escape_and_duplicate_window_are_rejected(self):
        for name in ('../first.json','/tmp/first.json','sub\\first.json'):
            with self.subTest(name=name),self.assertRaisesRegex(ValueError,'BASENAME'):
                plan(self.save([{**self.row,'file':name}]))
        with self.assertRaisesRegex(ValueError,'CONTIGUOUS_COMPLETE'):plan(self.save([self.row,self.row]))
    def test_percentile_is_unknown_without_samples_and_interpolates(self):
        self.assertIsNone(percentile([]));self.assertEqual(percentile([3]),3)
        self.assertAlmostEqual(percentile([0,10]),9.5)
