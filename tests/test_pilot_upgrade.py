"""Portable configuration, controller pins and rollback boundary guards."""
import json
from pathlib import Path
import tempfile
import unittest

from tools import upgrade_userid_pilot as tool


class PilotUpgradeGuards(unittest.TestCase):
    def test_controller_bytes_are_pinned_before_import(self):
        with tempfile.TemporaryDirectory() as name:
            path=Path(name)/'controller.py';path.write_text("raise RuntimeError('private script executed')")
            with self.assertRaisesRegex(ValueError,'PINNED_WEB_CONTROLLER_REQUIRED'):tool.load_controller(path)

    def test_plan_never_imports_runtime_connects_or_creates_state(self):
        with tempfile.TemporaryDirectory() as name:
            root=Path(name);config=root/'deployment.json'
            body=dict(runtime=dict(code_root=str(root/'releases/old'),data_root=str(root/'pilot/data')))
            config.write_text(json.dumps(body))
            result=tool.upgrade(config,Path(tool.__file__).with_name('install_userid_web.py'))
            self.assertEqual(result['status'],'USERID_PILOT_UPGRADE_PLAN')
            self.assertFalse((root/'pilot').exists())
            self.assertEqual(json.loads(config.read_text()),body)

    def test_private_exceptions_are_not_repeated_in_public_reports(self):
        self.assertEqual(tool.public_error(RuntimeError('password=private-value SELECT secret')),{'error_type':'RuntimeError'})
        self.assertEqual(tool.public_error(ValueError('SOURCE_ATTEMPT_BUDGET_NOT_RESET'))['code'],'SOURCE_ATTEMPT_BUDGET_NOT_RESET')
