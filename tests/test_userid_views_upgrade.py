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

    def test_errors_keep_sqlstate_without_raw_database_message(self):
        class Cancelled(Exception):sqlstate='57014'
        self.assertEqual(tool.public_error(Cancelled('password=private SQL=private')),
                         {'error_type':'Cancelled','sqlstate':'57014'})

    def test_only_pre_switch_journal_refreshes_process_inventory(self):
        import tempfile
        from unittest.mock import patch
        c,_=tool.load_controller(Path(__file__).resolve().parents[1]/'tools/install_userid_web.py')
        c.OLD_SHA=tool.ACCEPTED[1]
        with tempfile.TemporaryDirectory() as d:
            root=Path(d);cfg=root/'config.json';state=root/'viewer';(state/'private').mkdir(parents=True)
            body={'runtime':{'enabled_roles':['ingest','analysis','web'],'code_root':str(root/'code'),
                             'data_root':str(root/'data')},'legacy':None}
            roles={r:process(i+1,r) for i,r in enumerate(('ingest','analysis','web','supervisor','history'))}
            for r in ('supervisor','history'):roles[r]['running']=False
            original=dict(config=body,roles=deepcopy(roles),desired={'roles':['ingest','analysis','web']},source={'next_ns':'100'})
            fresh=deepcopy(original);fresh['source']['next_ns']='200';fresh['roles']['ingest']=process(99,'ingest')
            target=root/'release'
            journal=dict(format=tool.FORMAT,release=tool.RELEASE,current_config=str(cfg.resolve()),
                         new_code=str(target.resolve()),original_config=body,phase='PREPARED',baseline=original)
            path=state/'private/Web_Switch.local.json';c.save(path,journal)
            with patch.object(c,'rpc',return_value=fresh):
                self.assertTrue(tool.refresh_prepared_journal(c,body,cfg,target,state))
            self.assertEqual(c.read(path)['baseline']['roles']['ingest']['pid'],99)
            self.assertEqual(c.read(state/'private/Web_Switch_Previous.local.json')['baseline'],original)
            changed=c.read(path);changed['phase']='OLD_WEB_STOPPED';c.save(path,changed)
            with patch.object(c,'rpc',side_effect=AssertionError('no rebase after web switch')):
                self.assertFalse(tool.refresh_prepared_journal(c,body,cfg,target,state))
