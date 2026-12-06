import json
import os
from pathlib import Path
import subprocess
import sys
import time
from unittest.mock import patch
from tools import repair_userid_persistence as repair
from .test_ingest_expiry2_upgrade_pg import NativeIngestUpgrade
from .userid_runtime_fixtures import CODE


class NativePersistenceRecovery(NativeIngestUpgrade):
    def cancel_ingest_publication(self):
        result=super().cancel_ingest_publication();self.clear_original_failure=result[0];return result

    def stopped_expiry2(self):
        before=self.exhausted(clear_failure=False);failed=self.run_upgrade()
        self.assertEqual(failed['status'],'EXPIRY2_INGEST_STOPPED',failed)
        self.assertEqual(failed['failure']['code'],'POSTGRESQL_57014',failed)
        self.expiry2_config=self.state/'deployment.json';self.expiry2_checkpoint=self.state/'data/ingest.json'
        self.expiry2_bytes=self.expiry2_checkpoint.read_bytes()
        self.persist_root=self.folder/'persist code';self.persist_state=self.folder/'persist control'
        self.persist_ref=subprocess.check_output(['git','-C',str(CODE),'rev-parse',os.environ.get('P24_PERSIST1_REF',repair.RELEASE)],text=True).strip()
        for args in (['clone','--shared','--no-checkout',str(CODE),str(self.persist_root)],
                     ['-C',str(self.persist_root),'checkout','--detach',self.persist_ref],
                     ['-C',str(self.persist_root),'remote','set-url','origin',self.c.ORIGIN]):
            subprocess.run(['git',*args],check=True,capture_output=True)
        self.addCleanup(self.stop_persist)
        return before

    def persist_control(self,action):
        env=dict(root=str(self.persist_root),config=str(self.persist_state/'deployment.json'),sha=repair.NEW_SHA,
            action=action,baseline=dict(helper=str(self.helper),controller=str(self.controller)))
        run=subprocess.run([sys.executable,'-B',str(Path(repair.__file__).resolve()),'_control'],input=json.dumps(env),
            capture_output=True,text=True,cwd=CODE,timeout=30)
        value=json.loads(run.stdout);self.assertNotEqual(value.get('status'),'CONTROL_FAILED',value);return value

    def stop_persist(self):
        if (self.persist_state/'data/owner.json').exists():
            self.persist_control('stop')
            until=time.monotonic()+15
            while time.monotonic()<until:
                if not self.persist_control('status')['role']['running']:break
                time.sleep(.2)

    def recover_persistence(self):
        with patch.object(repair,'RELEASE',self.persist_ref):
            return repair.repair(self.expiry2_config,self.helper,self.controller,apply=True,base_path=CODE/'tools/upgrade_userid_ingest.py',
                release=self.persist_root,state=self.persist_state,timeout=30)

    def test_frozen_expiry2_failure_recovers_once_with_unchanged_checkpoints_and_web_analysis(self):
        before=self.stopped_expiry2();self.clear_original_failure()
        result=self.recover_persistence()
        self.assertEqual(result['status'],'PERSIST1_INGEST_COLLECTING',result)
        self.assertTrue(result['other_worker_pids_preserved']);self.assertEqual(result['write_batch_limit'],512)
        self.assertIsNotNone(result['persistence']);self.assertLessEqual(result['persistence']['completed_in_transaction'],result['persistence']['total'])
        self.assertGreater(int(result['source_after']['next_ns']),int(before['source']['next_ns']))
        self.assertEqual(self.expiry2_bytes,self.expiry2_checkpoint.read_bytes())
        self.assertEqual(self.old_bytes,self.old_checkpoint.read_bytes())
        after=self.inspect()
        for role in ('analysis','web'):self.assertTrue(self.c.same_process(before['roles'][role],after['roles'][role]))
        self.assertEqual(self.recover_persistence()['status'],'PERSIST1_INGEST_ALREADY_RUNNING')
        self.assertNotIn('synthetic-install-password',json.dumps(result))

    def test_persistent_failure_keeps_one_attempt_and_refuses_another_allowance(self):
        before=self.stopped_expiry2();result=self.recover_persistence()
        self.assertEqual(result['status'],'PERSIST1_INGEST_STOPPED',result)
        self.assertEqual(result['failure']['code'],'POSTGRESQL_57014',result)
        self.assertEqual(result['source_after']['next_ns'],before['source']['next_ns'])
        checkpoint=self.persist_state/'data/ingest.json';original=checkpoint.read_bytes()
        with self.assertRaisesRegex(ValueError,'FIXED_INGEST_ALREADY_ATTEMPTED_SEND_REPORT'):self.recover_persistence()
        self.assertEqual(checkpoint.read_bytes(),original);self.assertEqual(self.expiry2_bytes,self.expiry2_checkpoint.read_bytes())
