"""Read-only staged-page diagnosis before changing the live web."""
from types import SimpleNamespace
import tempfile
from pathlib import Path
import unittest
from .userid_web_fixtures import WebFixture,SECRET,UID
from tools.inspect_userid_cases import inspect


class CaseInspection(WebFixture,unittest.TestCase):
    def test_profiles_default_views_without_exporting_users_or_writing(self):
        self.seed();before=self.repo.source_status(self.scope)
        with tempfile.TemporaryDirectory() as d:
            cfg=SimpleNamespace(runtime={'database_name':self.connection['dbname']},instance='wp02-native-test',scope=self.scope,
                data=Path(d),secrets=lambda:{'database':self.connection,'web_secret':SECRET})
            value=inspect(cfg)
        self.assertEqual(value['status'],'READ_ONLY_CASES_PROFILE')
        self.assertTrue(all(v['http_status']==200 for v in value['pages'].values()),value)
        self.assertEqual(before,self.repo.source_status(self.scope));self.assertNotIn(UID,str(value))
