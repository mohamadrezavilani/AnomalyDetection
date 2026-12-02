"""Two real publishers racing successful source reads; persistent attempt budgets."""
import threading
import time
from http.server import ThreadingHTTPServer

from userid_product.analysis.runner import run_one
from userid_product.runtime.files import read
from userid_product.runtime.operations import prepare
from userid_product.runtime.processes import start, status, stop
from userid_product.runtime.workers import history_step, ingest_step
from userid_product.storage import Database, Repository
from .userid_runtime_fixtures import configuration, change
from .userid_storage_fixtures import T, FIVE, batch, hit


class PublicationFenceOracles:
    def fence_case(self, role):
        cfg=configuration(self.folder/role,self.connection,scope=self.scope+':'+role,roles=[role],
            history=dict(start_ns=str(T),end_ns=str(T+FIVE)) if role=='history' else None)
        prepare(cfg,apply=True)
        other=Database(self.connection,expected_database=self.connection['dbname'],instance_id='wp02-native-test')
        self.addCleanup(other.close)
        competitor=Repository(other)
        def publish(at, rows):
            cert,bodies=batch(cfg.scope,rows,start=at)
            return competitor.publish(cert,bodies,expected_publication_epoch=competitor.source_status(cfg.scope)['publication_epoch'],history=True)
        def drain():
            while self.repo.select_work(cfg.scope):
                self.assertEqual(run_one(self.repo,cfg.scope)['status'],'ANALYSIS_COMMITTED')
        for at in (T,T+FIVE):
            self.assertEqual(publish(at,[hit(rid=at//FIVE,doc=str(at),start=at)])['status'],'PUBLISHED')
        drain()
        rows=[hit(rid=(T+FIVE)//FIVE,doc=str(T+FIVE),start=T+FIVE)]
        from .test_userid_runtime_pg import Source
        class RacingSource(Source):
            calls=0
            def records(reader):
                yield from super().records()
                RacingSource.calls+=1
                rows.append(hit(rid=100+len(rows),doc='late-'+str(len(rows)),start=T+FIVE))
                self.assertEqual(publish(T+FIVE,rows)['status'],'PUBLISHED')
        return cfg,history_step if role=='history' else ingest_step,RacingSource,drain

    def fence_steps(self, role, conflicts):
        from .test_userid_runtime_pg import Source
        cfg,step,racing,drain=self.fence_case(role)
        target=T+2*FIVE if role=='ingest' else T
        now=T+(3 if role=='ingest' else 2)*FIVE+60_000_000_000
        before=self.repo.source_status(cfg.scope)
        prior_counts=read(cfg.data/'history.json',{}).get('counts')
        for count in range(conflicts):
            receipt=step(cfg,self.repo,reader_factory=racing,now_ns=now)
            self.assertEqual(receipt['status'],'WAITING_FOR_PUBLICATION_FENCE')
            self.assertEqual(self.attempts(cfg,role),0)
            source=self.repo.source_status(cfg.scope)
            self.assertEqual(int(source['next_ns']),T+2*FIVE)
            self.assertEqual(source['publication_epoch'],before['publication_epoch']+count+1)
            saved=read(cfg.data/(role+'.json'))
            if role=='history':
                self.assertEqual(saved['next_ns'],str(target));self.assertFalse(saved['complete'])
                self.assertEqual(saved.get('counts'),prior_counts);self.assertTrue(saved['coverage_known'])
                self.assertEqual(saved.get('receipts',{}),{})
            else:self.assertEqual(saved['jobs'][0]['start_ns'],str(target))
            drain()
        self.assertEqual(racing.calls,conflicts)
        receipt=step(cfg,self.repo,reader_factory=Source,now_ns=now)
        self.assertEqual(receipt['status'],'REPLAY_UNCHANGED' if role=='history' else 'PUBLISHED')
        for table,column in (('requests','logical_window_ns'),('source_documents','window_ns'),('window_history','start_ns')):
            row=self.db.conn.execute(f'SELECT count(*) AS n FROM userid.{table} WHERE source_scope=%s AND {column}=%s',(cfg.scope,target)).fetchone()
            self.assertEqual(row['n'],1,table)
        if role=='history':
            self.assertTrue(receipt['coverage_known']);self.assertEqual(receipt['completion_status'],'COMPLETE')
            self.assertEqual(receipt['counts']['processed'],1);self.assertEqual(receipt['counts']['unchanged'],1)
            self.assertEqual(int(self.repo.source_status(cfg.scope)['next_ns']),T+2*FIVE)
            complete=step(cfg,self.repo,now_ns=now)
            self.assertEqual(complete['status'],'COMPLETE');self.assertEqual(complete['counts'],receipt['counts'])
        else:
            self.assertEqual(int(self.repo.source_status(cfg.scope)['next_ns']),T+3*FIVE)
            replay=step(cfg,self.repo,reader_factory=Source,now_ns=now)
            self.assertEqual(replay['status'],'REPLAY_UNCHANGED');self.assertTrue(replay['recheck'])

    def test_three_publication_fence_conflicts_refund_both_source_jobs_and_publish_once(self):
        for role in ('ingest','history'):
            with self.subTest(role=role):self.fence_steps(role,3)

    def test_one_history_fence_conflict_keeps_known_complete_coverage(self):
        self.fence_steps('history',1)

    def test_two_real_source_failures_survive_publication_conflicts_and_third_still_blocks(self):
        from .test_userid_runtime_pg import Source
        for role in ('ingest','history'):
            with self.subTest(role=role):
                cfg,step,racing,drain=self.fence_case(role)
                now=T+(3 if role=='ingest' else 2)*FIVE+60_000_000_000
                class Broken(Source):
                    calls=0
                    def records(reader):
                        Broken.calls+=1
                        yield from super().records()
                        raise TimeoutError('synthetic source failure')
                for _ in range(2):
                    with self.assertRaises(TimeoutError):step(cfg,self.repo,reader_factory=Broken,now_ns=now)
                for _ in range(3):
                    self.assertEqual(step(cfg,self.repo,reader_factory=racing,now_ns=now)['status'],'WAITING_FOR_PUBLICATION_FENCE')
                    self.assertEqual(self.attempts(cfg,role),2)
                    drain()
                with self.assertRaises(TimeoutError):step(cfg,self.repo,reader_factory=Broken,now_ns=now)
                with self.assertRaisesRegex(ValueError,'ATTEMPTS_EXHAUSTED'):
                    step(cfg,self.repo,reader_factory=Broken,now_ns=now)
                self.assertEqual(Broken.calls,3);self.assertEqual(self.attempts(cfg,role),3)

    def fence_process(self, role, *, operator_stop=False):
        from .test_userid_runtime_pg import FakeElastic,wait
        from compact_behavior.extract import instant
        import json
        # Keep the clock cushion while respecting the deployment minimum of 30s.
        now=time.time_ns();lag=max(30,(now//1_000_000_000-45)%300)
        eligible=((now-lag*1_000_000_000)//FIVE)*FIVE
        seed=eligible-(3 if role=='ingest' else 2)*FIVE
        target=seed+2*FIVE if role=='ingest' else seed
        scope=self.scope+':fence:'+role
        def doc(at):return hit(rid=at//FIVE,doc=str(at),start=at)
        def publish(repo, at, rows):
            cert,bodies=batch(scope,rows,start=at,seen=str(time.time_ns()))
            return repo.publish(cert,bodies,expected_publication_epoch=repo.source_status(scope)['publication_epoch'],history=True)
        def drain(repo):
            while repo.select_work(scope):self.assertEqual(run_one(repo,scope)['status'],'ANALYSIS_COMMITTED')
        rows=[doc(seed+FIVE)];epochs=[];source_attempts=[];errors=[]
        limit=1 if operator_stop else 3
        class RacingSource(FakeElastic):
            def do_POST(reader):
                if '/_pit' in reader.path and len(epochs)<limit:
                    db=Database(self.connection,expected_database=self.connection['dbname'],instance_id='wp02-native-test')
                    try:
                        source_attempts.append(self.attempts(cfg,role))
                        rows.append(hit(rid=100+len(rows),doc='extra-'+str(len(rows)),start=seed+FIVE))
                        result=publish(Repository(db),seed+FIVE,rows)
                        self.assertEqual(result['status'],'PUBLISHED');epochs.append(result['publication_epoch'])
                        drain(Repository(db))
                    except Exception as exc:
                        errors.append(type(exc).__name__);reader.send_error(500);return
                    finally:db.close()
                if reader.path.startswith('/_search'):
                    body=json.loads(reader.rfile.read(int(reader.headers['Content-Length'])))
                    at=instant(body['query']['range']['@timestamp']['gte'])
                    current=rows if at==seed+FIVE else [doc(at)]
                    offset=(body.get('search_after') or [0])[0]
                    page=[dict(row,sort=[i+1]) for i,row in enumerate(current) if i>=offset][:body['size']]
                    reader.answer(dict(pit_id='synthetic-pit',timed_out=False,_shards=dict(total=1,successful=1,failed=0),
                        hits=dict(total=dict(value=len(current),relation='eq'),hits=page)))
                    return
                super().do_POST()
        server=ThreadingHTTPServer(('127.0.0.1',0),RacingSource)
        threading.Thread(target=server.serve_forever,daemon=True).start()
        self.addCleanup(server.server_close);self.addCleanup(server.shutdown)
        cfg=configuration(self.folder/role,self.connection,scope=scope,start=seed,roles=[role,'supervisor'],
            history=dict(start_ns=str(seed),end_ns=str(seed+FIVE)) if role=='history' else None,
            elastic=dict(host='http://127.0.0.1:'+str(server.server_port),index_pattern='synthetic-userid-*'))
        cfg=change(cfg,runtime={**cfg.runtime,'source_lag_seconds':lag});self.cfg=cfg
        prepare(cfg,apply=True)
        for at in (seed,seed+FIVE):self.assertEqual(publish(self.repo,at,[doc(at)])['status'],'PUBLISHED')
        drain(self.repo);start(cfg)
        pid=status(cfg)[role]['pid']
        if operator_stop:
            wait(lambda:(status(cfg)[role].get('last_result') or {}).get('status')=='WAITING_FOR_PUBLICATION_FENCE',15)
            self.assertEqual(self.attempts(cfg,role),0)
            self.assertEqual(stop(cfg)['status'],'STOPPED')
            self.assertFalse(status(cfg)[role]['running'])
            self.assertEqual(int(self.repo.source_status(scope)['next_ns']),seed+2*FIVE)
            start(cfg)
        if role=='history':
            wait(lambda:status(cfg)[role]['state']=='COMPLETE' and not status(cfg)[role]['running'],25)
            saved=read(cfg.data/'history.json')
            self.assertTrue(saved['coverage_known']);self.assertTrue(saved['complete']);self.assertEqual(saved['attempts'],0)
            self.assertEqual(saved['counts']['processed'],1);self.assertEqual(saved['counts']['unchanged'],1)
            self.assertEqual(saved['next_ns'],str(target+FIVE))
            self.assertEqual(int(self.repo.source_status(scope)['next_ns']),seed+2*FIVE)
        else:
            wait(lambda:int(self.repo.source_status(scope)['next_ns'])>target,25)
            self.assertTrue(status(cfg)[role]['running'])
        if not operator_stop:self.assertEqual(status(cfg)[role]['pid'],pid)
        self.assertTrue(status(cfg)['supervisor']['running'])
        self.assertIsNone(status(cfg)[role].get('failure'))
        self.assertEqual(errors,[]);self.assertEqual(len(epochs),limit);self.assertEqual(source_attempts,[1]*limit)
        for table,column in (('requests','logical_window_ns'),('source_documents','window_ns'),('window_history','start_ns')):
            row=self.db.conn.execute(f'SELECT count(*) AS n FROM userid.{table} WHERE source_scope=%s AND {column}=%s',(scope,target)).fetchone()
            self.assertEqual(row['n'],1,table)

    def test_supervised_ingest_resumes_after_three_competing_publications(self):
        self.fence_process('ingest')

    def test_supervised_history_completes_after_three_competing_publications(self):
        self.fence_process('history')

    def test_operator_stop_during_publication_fence_wait_is_preserved(self):
        self.fence_process('ingest',operator_stop=True)
