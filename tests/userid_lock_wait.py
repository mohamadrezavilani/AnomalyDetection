"""Real rollback, persistent source budgets and supervised publication contention."""
import threading
from http.server import ThreadingHTTPServer

from userid_product.analysis.runner import run_one
from userid_product.runtime.files import read
from userid_product.runtime.operations import prepare
from userid_product.runtime.processes import start,status,stop
from userid_product.runtime.workers import ingest_step,history_step,available_end
from userid_product.storage import Database,Repository
from .userid_runtime_fixtures import configuration,change
from .userid_storage_fixtures import T,FIVE,hit,batch


class SourceLockOracles:
    def source_case(self,role):
        scope=self.scope+':'+role
        cfg=configuration(self.folder/role,self.connection,scope=scope,roles=[role],
            history=dict(start_ns=str(T),end_ns=str(T+FIVE)) if role=='history' else None)
        prepare(cfg,apply=True)
        from .test_userid_runtime_pg import Source
        if role=='history':
            ingest_step(cfg,self.repo,reader_factory=Source,now_ns=T+FIVE+60_000_000_000)
            self.assertEqual(run_one(self.repo,scope)['status'],'ANALYSIS_COMMITTED')
        return cfg,history_step if role=='history' else ingest_step

    def attempts(self,cfg,role):
        state=read(cfg.data/(role+'.json'))
        return state['attempts'] if role=='history' else state['jobs'][0]['attempts']

    def test_publication_lock_wait_preserves_budgets_and_registers_window_once(self):
        from .test_userid_runtime_pg import Source
        for role in ('ingest','history'):
            with self.subTest(role=role):
                cfg,step=self.source_case(role)
                blocked=Database(self.connection,expected_database=self.connection['dbname'],instance_id='wp02-native-test',lock_ms=100)
                self.addCleanup(blocked.close);repo=Repository(blocked)
                before=self.repo.source_status(cfg.scope)
                with self.repo.transaction():
                    self.repo._lock(cfg.scope)
                    for _ in range(5):
                        result=step(cfg,repo,reader_factory=Source,now_ns=T+FIVE+60_000_000_000)
                        self.assertEqual(result['status'],'WAITING_FOR_SOURCE_LOCK')
                        self.assertEqual(self.attempts(cfg,role),0)
                        self.assertEqual(self.repo.source_status(cfg.scope),before)
                result=step(cfg,repo,reader_factory=Source,now_ns=T+FIVE+60_000_000_000)
                self.assertEqual(result['status'],'REPLAY_UNCHANGED' if role=='history' else 'PUBLISHED')
                self.assertEqual(int(repo.source_status(cfg.scope)['next_ns']),T+FIVE)
                for table in ('requests','behaviors','source_documents'):
                    self.assertEqual(self.db.conn.execute(f'SELECT count(*) AS n FROM userid.{table} WHERE source_scope=%s',(cfg.scope,)).fetchone()['n'],1)
                if role=='history':
                    self.assertTrue(result['history_complete']);self.assertTrue(result['coverage_known'])
                    self.assertEqual(result['counts']['processed'],1);self.assertEqual(result['counts']['unchanged'],1)
                again=step(cfg,repo,reader_factory=Source,now_ns=T+FIVE+60_000_000_000)
                self.assertEqual(again['status'],'COMPLETE' if role=='history' else 'IDLE')

    def test_real_source_failures_keep_three_attempt_cap_across_database_waits(self):
        from .test_userid_runtime_pg import Source
        for role in ('ingest','history'):
            with self.subTest(role=role):
                cfg,step=self.source_case(role)
                class Broken(Source):
                    calls=0
                    def records(self):
                        Broken.calls+=1
                        yield from super().records()
                        raise TimeoutError('synthetic source failure')
                for _ in range(2):
                    with self.assertRaises(TimeoutError):step(cfg,self.repo,reader_factory=Broken,now_ns=T+FIVE+60_000_000_000)
                blocked=Database(self.connection,expected_database=self.connection['dbname'],instance_id='wp02-native-test',lock_ms=100)
                self.addCleanup(blocked.close)
                with self.repo.transaction():
                    self.repo._lock(cfg.scope)
                    for _ in range(4):
                        result=step(cfg,Repository(blocked),reader_factory=Source,now_ns=T+FIVE+60_000_000_000)
                        self.assertEqual(result['status'],'WAITING_FOR_SOURCE_LOCK');self.assertEqual(self.attempts(cfg,role),2)
                with self.assertRaises(TimeoutError):step(cfg,self.repo,reader_factory=Broken,now_ns=T+FIVE+60_000_000_000)
                with self.assertRaisesRegex(ValueError,'ATTEMPTS_EXHAUSTED'):step(cfg,self.repo,reader_factory=Broken,now_ns=T+FIVE+60_000_000_000)
                self.assertEqual(Broken.calls,3);self.assertEqual(self.attempts(cfg,role),3)

    def contended_process(self,role,*,operator_stop=False):
        from .test_userid_runtime_pg import FakeElastic,wait
        class Timed(FakeElastic):
            def do_POST(self):
                if '/_pit' in self.path:self.server.pit_reads+=1
                if role=='history' and '/_pit' in self.path:
                    self.server.started.set()
                    if not self.server.release.wait(15):self.send_error(500);return
                return super().do_POST()
        server=ThreadingHTTPServer(('127.0.0.1',0),Timed)
        server.pit_reads=0
        server.started=threading.Event();server.release=threading.Event()
        if role=='ingest':server.release.set()
        threading.Thread(target=server.serve_forever,daemon=True).start()
        self.addCleanup(server.server_close);self.addCleanup(server.shutdown);self.addCleanup(server.release.set)
        at=available_end(self.cfg)-(FIVE if role=='history' else 2*FIVE)
        self.scope+=':'+role+':supervised'
        self.cfg=configuration(self.folder/('supervised-'+role),self.connection,scope=self.scope,start=at,
            roles=[role,'supervisor'],history=dict(start_ns=str(at),end_ns=str(at+FIVE)) if role=='history' else None,
            elastic=dict(host='http://127.0.0.1:'+str(server.server_port),index_pattern='synthetic-userid-*'))
        if role=='history':self.cfg=change(self.cfg,runtime={**self.cfg.runtime,'source_lag_seconds':300})
        cfg=self.cfg;prepare(cfg,apply=True)
        cert,bodies=batch(self.scope,[hit('12',rid=at//FIVE,doc=str(at),start=at)],start=at,seen=str(at+FIVE))
        self.repo.publish(cert,bodies,expected_publication_epoch=self.repo.source_status(self.scope)['publication_epoch'])
        if role=='history':
            self.assertEqual(run_one(self.repo,self.scope)['status'],'ANALYSIS_COMMITTED')
            start(cfg);self.assertTrue(server.started.wait(10));self.repo.request_reanalysis(self.scope,str(at))
        observed={}
        def held(stage):
            if stage!='before_ack':return
            if role=='ingest':start(cfg)
            else:server.release.set()
            wait(lambda:(status(cfg)[role].get('last_result') or {}).get('status')=='WAITING_FOR_SOURCE_LOCK',18)
            item=status(cfg)[role];observed['pid']=item['pid']
            self.assertTrue(item['running']);self.assertEqual(item['state'],'WAITING')
            self.assertEqual(self.attempts(cfg,role),0)
            self.assertEqual(int(self.repo.source_status(self.scope)['next_ns']),at+FIVE)
            if operator_stop:
                self.assertEqual(stop(cfg)['status'],'STOPPED')
                self.assertFalse(status(cfg)[role]['running'])
        receipt=run_one(self.repo,self.scope,fault=held)
        self.assertEqual(receipt['status'],'ANALYSIS_COMMITTED')
        if operator_stop:
            self.assertFalse(status(cfg)[role]['running'])
            # The stop monitor and retry sleep both tick once a second. A new
            # read may start before the stop is observed; that genuine in-flight
            # attempt stays consumed. The observed rolled-back wait was zero.
            pending=self.attempts(cfg,role)
            self.assertIn(pending,(0,1))
            if pending:self.assertGreaterEqual(server.pit_reads,2)
            start(cfg)
        if role=='history':
            wait(lambda:int(read(cfg.data/'history.json',{}).get('next_ns',at))==at+FIVE,15)
            saved=read(cfg.data/'history.json');self.assertTrue(saved['complete']);self.assertEqual(saved['counts']['processed'],1)
            self.assertEqual(int(self.repo.source_status(self.scope)['next_ns']),at+FIVE)
        else:
            wait(lambda:int(self.repo.source_status(self.scope)['next_ns'])>=at+2*FIVE,15)
            if not operator_stop:self.assertEqual(status(cfg)[role]['pid'],observed['pid'])
            self.assertTrue(status(cfg)[role]['running'])
        n=self.db.conn.execute('SELECT count(*) AS n FROM userid.requests WHERE source_scope=%s AND logical_window_ns>=%s AND logical_window_ns<%s',
            (self.scope,at,at+(FIVE if role=='history' else 2*FIVE))).fetchone()['n']
        self.assertEqual(n,1 if role=='history' else 2)

    def test_supervised_ingest_resumes_after_real_ad_commit_lock(self):
        self.contended_process('ingest')

    def test_supervised_history_resumes_after_real_ad_commit_lock(self):
        self.contended_process('history')

    def test_operator_stop_during_database_wait_is_preserved_and_restart_resumes(self):
        self.contended_process('ingest',operator_stop=True)
