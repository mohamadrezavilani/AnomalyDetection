"""Web upgrade guards preserve running or explicitly stopped collection."""
from copy import deepcopy
from pathlib import Path
import unittest
from tools import upgrade_userid_views as tool
from .test_web_only_install import process


class ViewsUpgrade(unittest.TestCase):
    def test_running_processing_identity_is_preserved(self):
        rows={r:process(i+1,r) for i,r in enumerate(('ingest','analysis'))}
        tool.preserve_processing(rows,deepcopy(rows))
        for change in ({'pid':100},{'token':'a'*32},{'running':False}):
            altered=deepcopy(rows);altered['ingest'].update(change)
            with self.assertRaisesRegex(ValueError,'OWNER_CHANGED'):tool.preserve_processing(rows,altered)

    def test_preexisting_stopped_ingest_does_not_prevent_web_and_is_not_resumed(self):
        rows={r:process(i+1,r) for i,r in enumerate(('ingest','analysis','web','supervisor','history'))}
        for r in ('ingest','web','supervisor','history'):rows[r]['running']=False
        info=dict(config=dict(runtime=dict(enabled_roles=['ingest','analysis','web']),legacy=None),
                  desired={'roles':['ingest','analysis','web']},roles=rows)
        tool.baseline(info);tool.preserve_processing(rows,deepcopy(rows))
        after=deepcopy(rows);after['ingest']['running']=True
        with self.assertRaisesRegex(ValueError,'EXTERNALLY'):tool.preserve_processing(rows,after)

    def test_controller_bytes_are_still_the_accepted_immutable_controller(self):
        c,path=tool.load_controller(Path(__file__).resolve().parents[1]/'tools/install_userid_web.py')
        self.assertEqual(c.WEB_SHA,tool.WEB_SHA)
        self.assertEqual(c.RELEASE,tool.RELEASE)
        self.assertEqual(c.SCRIPT,Path(tool.__file__).resolve())
