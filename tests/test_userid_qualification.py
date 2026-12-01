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

    def timing_row(self,seconds=1.6,first=.2):
        return dict(start_ns=1795859400000000000,revision=1,analysis_revision=2,first_analysis_revision=1,
            publication_ns=100,first_ack_ns=200,current_ack_ns=300,seconds=seconds,first_seconds=first)

    def test_timing_summary_separates_current_ack_and_missing_receipts(self):
        from userid_product.storage.timing import timing_summary
        timing=timing_summary([self.timing_row()])
        self.assertEqual(timing['first_analysis']['p95_seconds'],.2);self.assertEqual(timing['p95_seconds'],1.6)
        timing=timing_summary([self.timing_row(seconds=None)])
        self.assertIsNone(timing['p95_seconds']);self.assertEqual(timing['current_analysis']['measurement_status'],'UNMEASURED')
        self.assertEqual(timing['first_analysis']['samples'],1)

    def test_timing_sample_coverage_never_counts_unknown_as_zero(self):
        from userid_product.storage.timing import timing_summary
        timing=timing_summary([self.timing_row(seconds=None),self.timing_row()])
        self.assertEqual((timing['current_analysis']['samples'],timing['current_analysis']['total_windows'],timing['current_analysis']['unmeasured_windows']),(1,2,1))
        self.assertEqual(timing['p95_seconds'],1.6);self.assertEqual(timing['current_analysis']['measurement_status'],'PARTIAL')
        self.assertIsNone(timing['latest_analysis']['seconds'])

    def test_empty_timing_and_missing_first_are_not_fabricated(self):
        from userid_product.storage.timing import timing_summary
        timing=timing_summary([]);self.assertEqual(timing['current_analysis']['measurement_status'],'NO_WINDOWS')
        self.assertIsNone(timing['p95_seconds']);self.assertIsNone(timing['latest_analysis'])
        timing=timing_summary([self.timing_row(first=None)])
        self.assertIsNone(timing['first_analysis']['p95_seconds']);self.assertEqual(timing['p95_seconds'],1.6)

    def test_timing_query_requires_bounded_window_count(self):
        from userid_product.storage.timing import timing_query
        for n in (0,1001,True):
            with self.subTest(n=n),self.assertRaisesRegex(ValueError,'TIMING_WINDOW_LIMIT'):timing_query('p24:test:timing',limit=n)
