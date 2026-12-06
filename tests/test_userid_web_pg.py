"""Native WP04 API and read projection tests. Missing DSN is a failure."""
from copy import deepcopy
from dataclasses import replace
import unittest
import uuid
from psycopg.types.json import Json
from contracts.userid.http import validate_reply
from compact_behavior.extract import digest
from userid_product.analysis import SUMMARY_VERSION,Policy
from userid_product.analysis.engine import evaluate
from userid_product.analysis.runner import run_one
from userid_product import read_model
from userid_product.web.query import filters
from .userid_web_fixtures import WebFixture,UID,DATE
from .userid_storage_fixtures import T,hit,FIVE


class NativeWeb(WebFixture,unittest.TestCase):
    def test_status_separates_first_and_current_ack_and_shows_missing_current_receipt(self):
        self.publish(self.rows(1),start=T);run_one(self.repo,self.scope)
        self.repo.request_reanalysis(self.scope,str(T));run_one(self.repo,self.scope)
        self.db.conn.execute("""UPDATE userid.commit_observations a SET observed_at_ns=p.observed_at_ns+
            CASE a.analysis_revision WHEN 1 THEN 200000000 ELSE 1600000000 END
            FROM userid.commit_observations p WHERE a.source_scope=%s AND a.kind='ANALYSIS'
            AND p.source_scope=a.source_scope AND p.start_ns=a.start_ns AND p.window_revision=a.window_revision AND p.kind='PUBLICATION'""",(self.scope,))
        reply=self.client.get('/api/v1/status');self.assertEqual(reply.status_code,200)
        body=reply.get_json();validate_reply(body);timing=body['data']['telemetry']
        self.assertEqual(timing['first_analysis']['p95_seconds'],.2);self.assertEqual(timing['current_analysis']['p95_seconds'],1.6)
        self.assertEqual(timing['latest_analysis']['analysis_revision'],2)
        self.db.conn.execute("DELETE FROM userid.commit_observations WHERE source_scope=%s AND kind='ANALYSIS' AND analysis_revision=2",(self.scope,))
        body=self.client.get('/api/v1/status').get_json();validate_reply(body);timing=body['data']['telemetry']
        self.assertIsNone(timing['p95_seconds']);self.assertIsNone(timing['latest_analysis']['seconds'])
        self.assertEqual(timing['first_analysis']['samples'],1);self.assertEqual(timing['current_analysis']['unmeasured_windows'],1)
        self.assertIn('اندازه‌گیری نشده',self.client.get('/readiness').get_data(as_text=True))

    def test_parallel_same_submission_commits_once(self):
        from concurrent.futures import ThreadPoolExecutor
        self.seed();payload=self.payload()
        def post_one(_):
            client=self.app.test_client();r=self.post(payload,client)
            return r.status_code,r.get_json()
        with ThreadPoolExecutor(max_workers=2) as pool:results=list(pool.map(post_one,range(2)))
        self.assertEqual([r[0] for r in results],[201,201])
        self.assertEqual(results[0][1]["data"]["feedback_id"],results[1][1]["data"]["feedback_id"])
        self.assertEqual(self.db.conn.execute("SELECT count(*) AS n FROM userid.feedback WHERE source_scope=%s",(self.scope,)).fetchone()["n"],1)

    def test_new_revision_does_not_inherit_feedback(self):
        self.seed();self.post(self.payload())
        self.publish(self.final_rows+[hit(UID,rid=9000,doc="revision-late",start=self.at)],start=self.at)
        run_one(self.repo,self.scope)
        detail=self.client.get("/api/v1/cases/"+self.case_key).get_json();validate_reply(detail)
        current=next(i for i in detail["data"]["findings"] if i["finding"]["finding_key"]==self.finding["finding_key"])
        self.assertGreater(current["finding"]["finding_revision"],self.finding["finding_revision"])
        self.assertIsNone(current["latest_feedback"])
        self.assertEqual(detail["data"]["case"]["state"],"ACTIVE")
        before=detail["data"]["summary"]
        read_model.rebuild(self.repo,self.scope,limit=200)
        after=self.client.get("/api/v1/cases/"+self.case_key).get_json()["data"]["summary"]
        self.assertEqual(before,after)

    def test_reviewed_raw_subject_is_retained_and_hash_only_never_fabricates(self):
        self.seed();result=self.client.get(self.witness_url()).get_json();validate_reply(result)
        # Some WP03 witnesses can be generic; HTTP explicitly identifies the
        # ones substantiating the typed target signal rather than inventing one.
        matching=[w for w in result["data"]["items"] if w["applicability"]=="MATCHES_SIGNAL"]
        self.assertTrue(matching)
        # The reviewed Identifier survives as a digest, while the generic
        # target snapshot need not retain the original. It cannot be unhashed.
        self.assertTrue(all(w["pinned"]["features"]["input"]["data"]["inquiry_subjects_v1"] for w in matching))
        self.assertTrue(all(w["subjects"] for w in matching))
        from userid_product.web.witnesses import subjects
        for w in matching:
            old=deepcopy(w["pinned"]);old["features"]["input"]["data"].pop("inquiry_values_v1",None)
            old["features"]["input"]["data"]["feature_snapshot"]["targets"]={}
            self.assertEqual(subjects(self.finding,old),[])

    def test_empty_source_and_warmup_are_distinct_from_normal(self):
        status=self.client.get("/api/v1/status");validate_reply(status.get_json())
        self.assertIsNone(status.get_json()["data"]["latest"])
        self.publish(self.rows());run_one(self.repo,self.scope)
        status=self.client.get("/api/v1/status").get_json();validate_reply(status)
        self.assertIn("INSUFFICIENT_DATA",status["data"]["latest"]["health"]["actor_rate"])
        self.assertEqual(self.client.get("/api/v1/cases?date="+DATE).get_json()["data"]["items"],[])
        self.assertEqual(self.client.get("/readiness").status_code,200)

    def test_real_analysis_list_detail_and_exact_userid(self):
        detail=self.seed();self.assertEqual(detail["summary"]["identity"]["user_id"],UID)
        self.assertEqual(detail["summary"]["identity"]["kind"],"UNDETERMINED")
        before=self.repo.source_status(self.scope)
        for path in ("/api/v1/cases?date="+DATE,"/api/v1/cases/"+self.case_key,self.witness_url(),"/api/v1/cases/"+self.case_key+"/feedback"):
            result=self.client.get(path);self.assertEqual(result.status_code,200,result.data);validate_reply(result.get_json())
        for path in ("/cases?date="+DATE,"/cases/"+self.case_key,"/cases/"+self.case_key+"/feedback"):
            self.assertEqual(self.client.get(path).status_code,200)
        self.assertEqual(before,self.repo.source_status(self.scope))
        self.assertIn(UID.encode(),self.client.get("/cases/"+self.case_key).data)

    def test_feedback_csrf_idempotency_ledger_and_projection(self):
        self.seed();payload=self.payload()
        self.assertEqual(self.client.post("/api/v1/cases/"+self.case_key+"/feedback",json=payload).status_code,403)
        result=self.post(payload);self.assertEqual(result.status_code,201,result.data);validate_reply(result.get_json())
        replay=self.post(payload);self.assertTrue(replay.get_json()["data"]["replayed"])
        conflict={**payload,"note":"different"};self.assertEqual(self.post(conflict).status_code,409)
        detail=self.client.get("/api/v1/cases/"+self.case_key).get_json()["data"]
        self.assertEqual(next(i for i in detail["findings"] if i["finding"]["finding_key"]==payload["finding_key"])["latest_feedback"]["verdict"],"CONFIRMED")
        history=self.client.get("/api/v1/cases/"+self.case_key+"/feedback").get_json();validate_reply(history)
        self.assertEqual(len(history["data"]["items"]),1)
        self.assertEqual(history["data"]["items"][0]["reviewer"],"synthetic-operator")
        for f in detail["findings"]:
            p={**payload,"finding_key":f["finding"]["finding_key"],"finding_revision":f["finding"]["finding_revision"],"submission_id":uuid.uuid4().hex,"verdict":"DISMISSED"}
            self.assertEqual(self.post(p).status_code,201)
        detail=self.client.get("/api/v1/cases/"+self.case_key).get_json();validate_reply(detail)
        self.assertEqual(detail["data"]["case"]["state"],"RESOLVED")

    def test_dirty_window_rejects_review_but_future_window_does_not(self):
        self.seed();payload=self.payload()
        at=self.at+FIVE;self.publish(self.rows(start=at,first=3000),start=at)
        self.assertEqual(self.post(payload).status_code,201)
        self.publish(self.final_rows+[hit(UID,rid=9999,doc="late-root",start=self.at)],start=self.at)
        detail=self.client.get("/api/v1/cases/"+self.case_key).get_json()
        self.assertEqual(detail["data"]["summary"]["freshness"],"SOURCE_DIRTY")
        self.assertEqual(self.post({**payload,"submission_id":uuid.uuid4().hex}).status_code,409)

    def test_late_conflict_archives_case_keeps_feedback_and_exact_old_witness(self):
        self.seed();payload=self.payload();self.post(payload)
        old=self.client.get(self.witness_url()).get_json();validate_reply(old)
        conflicts=[hit("99",rid=2000+n,doc=f"conflict-{n}",start=self.at,message="Input:{}") for n in range(30)]
        self.publish(self.final_rows+conflicts,start=self.at);run_one(self.repo,self.scope)
        detail=self.client.get("/api/v1/cases/"+self.case_key);self.assertEqual(detail.status_code,200,detail.data)
        self.assertEqual(detail.get_json()["data"]["case"]["state"],"ARCHIVED")
        result=self.client.get(self.witness_url()).get_json();validate_reply(result)
        self.assertEqual(result["data"]["items"][0]["pinned"],old["data"]["items"][0]["pinned"])
        w=result["data"]["items"][0];self.assertGreater(w["current_revision"],w["pinned_revision"])
        behavior=self.client.get("/api/v1/behaviors/"+w["behavior_key"]).get_json()["data"]["behavior"]
        self.assertEqual(behavior["identity"]["status"],"CONFLICT")
        log=self.client.get("/api/v1/cases/"+self.case_key+"/feedback").get_json()["data"]["items"]
        self.assertEqual(len(log),1);self.assertFalse(log[0]["applies_to_current"])
        self.assertEqual(self.post({**payload,"submission_id":uuid.uuid4().hex}).status_code,409)

    def test_case_cursor_staleness_scope_service_and_member_guards(self):
        self.seed();client=self.make_app(page_size=1).test_client()
        first=client.get("/api/v1/cases",query_string=dict(date=DATE,state="ALL")).get_json()
        self.assertIsNotNone(first["next_cursor"])
        second=client.get("/api/v1/cases",query_string=dict(date=DATE,state="ALL",cursor=first["next_cursor"]))
        self.assertEqual(second.status_code,200,second.data)
        self.assertNotEqual(first["data"]["items"][0]["case_key"],second.get_json()["data"]["items"][0]["case_key"])
        self.post(self.payload())
        self.assertEqual(client.get("/api/v1/cases",query_string=dict(date=DATE,state="ALL",cursor=first["next_cursor"])).status_code,409)
        self.assertEqual(client.get("/api/v1/cases?date="+DATE+"&cursor=forged").status_code,400)
        self.assertEqual(client.get("/api/v1/cases?date="+DATE+"&service=unknown").get_json()["data"]["items"],[])
        other_scope="p24:web:"+uuid.uuid4().hex;self.repo.create_source(other_scope,str(T))
        from userid_product.web import create_app
        from .userid_web_fixtures import SECRET
        other=create_app(replace(self.config,source_scope=other_scope),self.connection,secret_key=SECRET).test_client()
        self.assertEqual(other.get("/api/v1/cases/"+self.case_key).status_code,404)
        p={**self.payload(),"finding_key":"a"*64};self.assertEqual(self.post(p).status_code,404)

    def test_projection_backfill_required_and_explicit_rebuild(self):
        self.seed()
        self.db.conn.execute("DELETE FROM userid.case_projection_windows WHERE source_scope=%s",(self.scope,))
        self.assertEqual(self.client.get("/api/v1/cases?date="+DATE).status_code,503)
        self.assertEqual(self.client.get("/api/v1/cases/"+self.case_key).status_code,503)
        cursor=None;total=0
        while True:
            result=read_model.rebuild(self.repo,self.scope,after_ns=cursor,limit=3)
            total+=result["windows"];cursor=result["after_ns"]
            if result["windows"]<3:break
        self.assertEqual(total,13)
        self.assertEqual(self.client.get("/api/v1/cases?date="+DATE).status_code,200)

    def test_bounded_rebuild_cli_plan_does_not_write(self):
        from contextlib import redirect_stdout
        import io,json,tempfile
        from pathlib import Path
        from userid_product.rebuild_cases import main
        self.publish(self.rows());run_one(self.repo,self.scope)
        before=self.db.conn.execute("SELECT epoch FROM userid.read_epochs WHERE source_scope=%s",(self.scope,)).fetchone()["epoch"]
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/"synthetic-test-connection.json";path.write_text(json.dumps(self.connection))
            argv=["--connection-json",str(path),"--database",self.connection["dbname"],"--instance-id","wp02-native-test","--source-scope",self.scope,"--limit","1"]
            with redirect_stdout(io.StringIO()) as out:self.assertEqual(main(argv),0)
            self.assertEqual(json.loads(out.getvalue())["status"],"PLAN_ONLY")
            self.assertEqual(before,self.db.conn.execute("SELECT epoch FROM userid.read_epochs WHERE source_scope=%s",(self.scope,)).fetchone()["epoch"])
            with redirect_stdout(io.StringIO()) as out:self.assertEqual(main(argv+["--apply"]),0)
            self.assertEqual(json.loads(out.getvalue())["windows"],1)
            self.assertEqual(before+1,self.db.conn.execute("SELECT epoch FROM userid.read_epochs WHERE source_scope=%s",(self.scope,)).fetchone()["epoch"])

    def test_projection_fault_rolls_back_analysis_and_ack(self):
        self.publish(self.rows());p=Policy()
        work=self.repo.snapshot(self.scope,str(T),model_version=p.model_version,summary_version=SUMMARY_VERSION,reference_windows=p.reference_windows,include_entities=True)
        result=evaluate(work)
        def fail(stage):
            if stage=="after_case_projection":raise RuntimeError("synthetic-projection-fault")
        with self.assertRaisesRegex(RuntimeError,"projection-fault"):
            self.repo.commit_analysis(work,result.summary,result.findings,entities=result.entities,fault=fail)
        for table in ("analysis_windows","case_projection_windows","read_epochs"):
            self.assertEqual(self.db.conn.execute(f"SELECT count(*) AS n FROM userid.{table} WHERE source_scope=%s",(self.scope,)).fetchone()["n"],0)
        self.assertIsNotNone(self.repo.select_work(self.scope))

    def test_many_findings_pages_cover_all_and_notes_on_later_page(self):
        self.seed();f=self.finding
        with self.repo.transaction():
            self.repo._lock(self.scope)
            for n in range(40):
                clone=deepcopy(f);clone["dimension"]=f["dimension"]+str(n)
                from contracts.userid.validate import finding_key
                clone["finding_key"]=finding_key(clone)
                self.db.conn.execute("INSERT INTO userid.findings VALUES(%s,%s,%s,%s,%s,%s,true)",
                    (self.scope,clone["finding_key"],self.at,clone["finding_revision"],digest(clone),Json(clone)))
                self.db.conn.execute("INSERT INTO userid.finding_history VALUES(%s,%s,%s,%s)",
                    (self.scope,clone["finding_key"],clone["finding_revision"],Json(clone)))
            rev=self.db.conn.execute("SELECT revision FROM userid.analysis_windows WHERE source_scope=%s AND start_ns=%s",(self.scope,self.at)).fetchone()["revision"]
            read_model.project_window(self.db.conn,self.scope,self.at,rev)
        # Synthetic storage rows intentionally exercise pagination, not detectors.
        keys=[];path="/api/v1/cases/"+self.case_key
        while path:
            r=self.client.get(path);self.assertEqual(r.status_code,200,r.data);d=r.get_json();validate_reply(d)
            self.assertTrue(d["data"]["core_truncated"])
            keys += [i["finding"]["finding_key"] for i in d["data"]["findings"]]
            path="/api/v1/cases/"+self.case_key+"?cursor="+d["next_cursor"] if d["next_cursor"] else None
        self.assertEqual(len(keys),len(set(keys)));self.assertGreater(len(keys),40)
        payload={**self.payload(),"finding_key":keys[-1],"note":"synthetic later-page note"}
        self.assertEqual(self.post(payload).status_code,201)
        path="/api/v1/cases/"+self.case_key;note=None
        while path:
            d=self.client.get(path).get_json()
            for item in d["data"]["findings"]:
                if item["finding"]["finding_key"]==keys[-1]:note=item["latest_feedback"]
            path="/api/v1/cases/"+self.case_key+"?cursor="+d["next_cursor"] if d["next_cursor"] else None
        self.assertEqual(note["note"],"synthetic later-page note")

    def test_r11_refusal_destination_is_visible_with_service_filter_and_rebuild(self):
        rows=[]
        from compact_behavior.extract import iso
        for n in range(20):
            root=hit(UID,rid=100+n,doc=f"refusal-{n}",path="Services.v1/InvoiceRegister",message="POST https://example.test/api HTTP/1.1 (G00010 | UserAccessObjectsDoesNotContainAccessObject)")
            root["_source"]["@timestamp"]=iso(T+(n*2+1)*1_000_000_000)
            action=deepcopy(root);action["_id"]=f"action-{n}";action["_source"].update(CallPath="DBPath.pishkhan24.application.ud_prc_userSessionHasAccess",message="(SQL Parameters: @action=v1/WaterBills)")
            rows += [root,action]
        self.publish(rows);run_one(self.repo,self.scope)
        for filters in (dict(date=DATE),dict(date=DATE,service="Services.v1/WaterBills")):
            response=self.client.get("/api/v1/cases",query_string=filters)
            self.assertEqual(response.status_code,200)
            self.assertTrue(response.get_json()["data"]["items"])
        self.db.conn.execute("UPDATE userid.case_projection_windows SET projection_version=1 WHERE source_scope=%s",(self.scope,))
        self.assertEqual(self.client.get("/api/v1/cases",query_string=dict(date=DATE)).status_code,503)
        read_model.rebuild(self.repo,self.scope)
        self.assertTrue(self.client.get("/api/v1/cases",query_string=dict(date=DATE,service="Services.v1/WaterBills")).get_json()["data"]["items"])

    def test_r13_status_distinguishes_latest_ack_and_pending_queue(self):
        self.seed()
        reply=self.client.get("/api/v1/status");self.assertEqual(reply.status_code,200)
        status=reply.get_json();validate_reply(status)
        self.assertGreater(status["data"]["telemetry"]["samples"],0)
        self.assertGreater(status["data"]["latest"]["coverage"]["identified_service_requests"],0)
        self.assertEqual(status["data"]["queue"]["windows"],0)
        self.publish(self.rows(start=self.at+FIVE,first=9000),start=self.at+FIVE)
        pending=self.client.get("/api/v1/status").get_json()["data"]
        self.assertEqual(pending["telemetry"]["last_ack_ns"],status["data"]["telemetry"]["last_ack_ns"])
        self.assertEqual(pending["queue"]["oldest_window_ns"],str(self.at+FIVE))

    def test_actual_read_only_transaction_and_postgres_timeout_mapping(self):
        self.seed();gateway=self.app.extensions["userid_gateway"]
        with gateway.session() as reader:
            self.assertEqual(reader.one("SHOW transaction_read_only")["transaction_read_only"],"on")
        from contextlib import contextmanager
        from dataclasses import replace
        from userid_product.web.repository import Gateway
        limited=replace(self.config,read_budget_ms=100)
        gateway=Gateway(limited,self.connection,gateway.cursors)
        class Slow:
            @contextmanager
            def session(inner):
                with gateway.session() as reader:
                    reader.execute("SELECT pg_sleep(0.2)");yield reader
        self.app.extensions["userid_gateway"]=Slow()
        # Route closure uses its originally supplied gateway: inject a separate app.
        from userid_product.web import create_app
        from .userid_web_fixtures import SECRET
        app=create_app(limited,self.connection,secret_key=SECRET,gateway=Slow())
        r=app.test_client().get("/api/v1/status");self.assertEqual(r.status_code,503)
        self.assertEqual(r.get_json()["data"]["code"],"READ_TIMEOUT");validate_reply(r.get_json())


class ExplorerWeb(WebFixture,unittest.TestCase):
    def page(self,**params):
        with self.app.extensions['userid_gateway'].session() as reader:return reader.behaviors(params)

    def test_behavior_keyset_userid_request_context_and_no_read_mutations(self):
        from .userid_storage_fixtures import iso
        rows=self.rows(5)
        for i,row in enumerate(rows):
            row['_source']['@timestamp']=iso(T+(i//2+1)*1_000_000_000)
            row['_source'].update(IP='192.0.2.1',UserAgent='<script>window.viewerXSS=1</script>')
        rows += self.rows(1,uid='99',first=100)
        self.publish(rows)
        self.app=self.make_app(page_size=2);self.client=self.app.test_client()
        before=self.repo.source_status(self.scope)
        found=[];cursor=None
        while True:
            page=self.page(user_id=UID,scope='all',**({'cursor':cursor} if cursor else {}))
            found += [r['request_id'] for r in page['items']]
            cursor=page['next_cursor']
            if not cursor:break
        self.assertEqual(found,[f'{n:032x}' for n in (5,4,3,2,1)])
        q=self.page(request_id=f'{1:032x}',scope='all')
        self.assertEqual(len(q['items']),1);row=q['items'][0]
        self.assertEqual(row['view']['ips'],['192.0.2.1'])
        for path in ('/','/users?user_id='+UID,'/behaviors/'+row['behavior_key']):
            response=self.client.get(path);self.assertEqual(response.status_code,200,response.data[:200])
            self.assertIn(UID,response.get_data(as_text=True))
            self.assertNotIn(b'<script>window.viewerXSS',response.data)
        self.assertEqual(before,self.repo.source_status(self.scope))

    def test_unknown_identity_pending_request_and_attempt_are_not_executions(self):
        rows=[hit(rid=1,doc='unknown'),hit(UID,rid=2,doc='pending',message='Input:{"Parameters":{"Identifier":"0000123"}}')]
        rows[0]['_source'].pop('UserID')
        root=hit(UID,rid=3,doc='denied',path='Services.v1/InvoiceRegister',message='POST https://example.test/api HTTP/1.1 (G00010 | UserAccessObjectsDoesNotContainAccessObject)')
        action=deepcopy(root);action['_id']='action';action['_source'].update(CallPath='DBPath.pishkhan24.application.ud_prc_userSessionHasAccess',message='(SQL Parameters: @action=v1/WaterBills)')
        self.publish(rows+[root,action])
        all_rows=self.page(scope='all')['items'];self.assertEqual(len(all_rows),3)
        missing=next(r for r in all_rows if r['request_id']==f'{1:032x}')
        self.assertEqual(missing['identity']['status'],'MISSING')
        pending=next(r for r in all_rows if r['request_id']==f'{2:032x}')
        self.assertIsNone(pending['occurred_at_ns'])
        attempts=self.page(scope='attempts')['items'];self.assertEqual(len(attempts),1)
        self.assertEqual(attempts[0]['view']['service'],'Services.v1/WaterBills')
        meaningful={r['request_id'] for r in self.page(scope='meaningful')['items']}
        self.assertEqual(meaningful,{f'{n:032x}' for n in (1,2,3)})
        self.assertEqual(pending['view']['label'],'درخواست ناتمام')
        page=self.client.get('/behaviors/'+attempts[0]['behavior_key'])
        self.assertEqual(page.status_code,200)
        self.assertIn('تلاش ردشده؛ اجرای موفق خدمت نیست',page.get_data(as_text=True))

    def test_cursor_invalidates_after_publication_and_time_end_is_exclusive(self):
        self.publish(self.rows(3));self.app=self.make_app(page_size=1)
        first=self.page(scope='all');self.assertIsNotNone(first['next_cursor'])
        self.publish(self.rows(1,first=99,start=T+FIVE),start=T+FIVE)
        from userid_product.web.config import WebError
        with self.assertRaises(WebError) as err:self.page(scope='all',cursor=first['next_cursor'])
        self.assertEqual(err.exception.code,'CURSOR_STALE')
        from userid_product.web.presentation import tehran
        end=tehran(T+1_000_000_000).replace(' ','T')
        self.assertEqual(self.page(**{'from':tehran(T).replace(' ','T'),'to':end,'scope':'all'})['items'],[])

    def test_ip_index_explicit_concurrent_build_and_exact_source_scoped_search(self):
        from userid_product.web.indexes import prepare
        rows=self.rows(2)
        for r in rows:r['_source']['IP']='::ffff:192.0.2.10'
        self.publish(rows)
        options=dict(expected_database=self.config.database,instance_id=self.config.instance_id)
        before=self.repo.source_status(self.scope)
        result=prepare(self.connection,**options)
        if result['status']=='IP_INDEX_PLANNED':
            response=self.client.get('/?ip=192.0.2.10&scope=all')
            self.assertEqual(response.status_code,503)
            self.assertIn('نمایهٔ جست‌وجوی IP',response.get_data(as_text=True))
        self.assertEqual(prepare(self.connection,apply=True,**options)['status'],'IP_INDEX_READY')
        self.assertEqual(len(self.page(ip='192.0.2.10',scope='all')['items']),2)
        self.assertEqual(self.page(ip='192.0.2.1',scope='all')['items'],[])
        self.assertFalse(prepare(self.connection,apply=True,**options)['database_mutated'])
        self.assertEqual(before,self.repo.source_status(self.scope))

    def test_cases_default_to_data_day_and_signals_link_only_current_real_findings(self):
        self.seed()
        cases=self.client.get('/cases');self.assertEqual(cases.status_code,200)
        self.assertIn(self.case_key,cases.get_data(as_text=True))
        with self.app.extensions['userid_gateway'].session() as reader:page=reader.signals({'user_id':UID,'service':'Services.v1/WaterBills'})
        self.assertTrue(page['items']);self.assertTrue(all(r['body']['status']=='ANOMALY' for r in page['items']))
        signals=self.client.get('/signals?user_id='+UID+'&service=Services.v1/WaterBills')
        self.assertEqual(signals.status_code,200,signals.data[:200])
        self.assertIn('/cases/'+self.case_key,signals.get_data(as_text=True))
        self.assertEqual(self.client.get('/status').status_code,200)


class OperatorViews(WebFixture,unittest.TestCase):
    def browser_result(self,view='services',**changes):
        values=dict(date=DATE,state='ALL',**changes)
        with self.app.extensions['userid_gateway'].session() as reader:
            return reader.case_browser(filters(values,self.scope),view)

    def test_three_distinct_views_legacy_filters_and_primary_witness_link(self):
        self.seed()
        for tab,view in [('services','services'),('sessions','users'),('cases','all')]:
            r=self.client.get('/incidents',query_string=dict(tab=tab,date=DATE,days='7',user_id=UID,service='Services.v1/WaterBills'))
            from urllib.parse import urlparse,parse_qs
            q=parse_qs(urlparse(r.location).query)
            self.assertEqual(q['view'],[view]);self.assertEqual(q['date'],[DATE]);self.assertEqual(q['days'],['7'])
            self.assertEqual(q['user_id'],[UID]);self.assertEqual(q['service'],['Services.v1/WaterBills'])
            page=self.client.get(r.location);self.assertEqual(page.status_code,200,page.data)
            self.assertIn('هدف و درخواست‌های شاهد',page.get_data(as_text=True))
        self.assertIn('view="services"',self.client.get('/cases?date='+DATE).get_data(as_text=True).replace('name="view" value=', 'view='))
        self.assertTrue(all(g['group_key'].startswith('Services.') for g in self.browser_result()['groups']))
        users=self.browser_result('users')['groups'];self.assertEqual([g['user_id'] for g in users],[UID])
        self.assertEqual(self.client.get('/cases?view=invalid').status_code,400)

    def test_multiple_cases_group_by_user_and_do_not_lose_group_pagination(self):
        self.seed()
        at=self.at+FIVE
        self.publish(self.rows(30,start=at,unique=True,first=6000),start=at);run_one(self.repo,self.scope)
        groups=self.browser_result('users')['groups']
        self.assertEqual(len(groups),1);self.assertGreaterEqual(groups[0]['cases'],2)
        self.assertGreaterEqual(len(groups[0]['items']),2)
        q=filters(dict(date=DATE,state='ALL'),self.scope)
        small=self.make_app(page_size=1)
        with small.extensions['userid_gateway'].session() as reader:
            first=reader.case_browser(q,'all');self.assertIsNotNone(first['next_cursor'])
        with small.extensions['userid_gateway'].session() as reader:
            second=reader.case_browser(q,'all',first['next_cursor'])
            self.assertNotEqual(first['groups'][0]['group_key'],second['groups'][0]['group_key'])
        with small.extensions['userid_gateway'].session() as reader:
            from userid_product.web.config import WebError
            with self.assertRaises(WebError):reader.case_browser(q,'users',first['next_cursor'])

    def test_dismissed_reason_is_replaced_even_with_old_writer_projection(self):
        detail=self.seed()
        candidates=[i['finding'] for i in detail['findings'] if i['is_current'] and i['finding']['status']=='ANOMALY']
        self.assertGreaterEqual(len(candidates),2)
        first=self.db.conn.execute('SELECT preview FROM userid.case_index WHERE source_scope=%s AND case_key=%s',(self.scope,self.case_key)).fetchone()['preview']
        dismissed=next(f for f in candidates if f['method']==first['method'])
        payload={**self.payload(),'finding_key':dismissed['finding_key'],'finding_revision':dismissed['finding_revision'],'verdict':'DISMISSED'}
        self.assertEqual(self.post(payload).status_code,201)
        # Simulate the still-running accepted collector writing a v2 projection.
        self.db.conn.execute('UPDATE userid.case_index SET preview=%s WHERE source_scope=%s AND case_key=%s',(Json(first),self.scope,self.case_key))
        fresh=self.client.get('/api/v1/cases/'+self.case_key).get_json();validate_reply(fresh)
        self.assertNotEqual(fresh['data']['summary']['preview'],{k:dismissed[k] for k in first})
        groups=self.browser_result('users')['groups']
        shown=next(c for g in groups for c in g['items'] if c['case_key']==self.case_key)
        self.assertNotEqual(shown['primary']['finding_key'],dismissed['finding_key'])
        self.assertNotIn(dismissed['finding_key'],fresh['data']['case']['explanation'])
        for f in candidates:
            self.post({**payload,'finding_key':f['finding_key'],'finding_revision':f['finding_revision'],'submission_id':uuid.uuid4().hex})
        result=self.client.get('/api/v1/cases/'+self.case_key).get_json();validate_reply(result)
        self.assertIsNone(result['data']['summary']['preview'])
        self.assertIn('ردنشده',result['data']['case']['explanation'])
        self.assertFalse(any(c['case_key']==self.case_key for g in self.browser_result('all')['groups'] for c in g['items']))

    def test_dirty_case_is_excluded_before_primary_list_pagination(self):
        self.seed()
        self.publish(self.final_rows+[hit(UID,rid=9990,doc='dirty',start=self.at)],start=self.at)
        self.assertFalse(any(c['case_key']==self.case_key for g in self.browser_result('all')['groups'] for c in g['items']))
        self.assertEqual(self.client.get('/api/v1/cases/'+self.case_key).get_json()['data']['summary']['freshness'],'SOURCE_DIRTY')

    def test_network_case_only_in_all_view_and_never_attributed_to_user(self):
        from compact_behavior.extract import iso
        rows=[]
        for i in range(120):
            h=hit(None,rid=3000+i,doc='network-'+str(i),path='Core.v1/LoginByOTP',message='POST https://example.test/api HTTP/1.1 (G00002 | SessionIsNotValid)')
            h['_source']['@timestamp']=iso(T+(i+1)*1_000_000_000)
            h['_source']['IP']='192.0.2.9';h['_source'].pop('UserID',None);rows.append(h)
        self.publish(rows);run_one(self.repo,self.scope)
        # Fixture builder field names are tested by extraction as well.
        all_cases=[c for g in self.browser_result('all')['groups'] for c in g['items']]
        self.assertTrue(any(c['entity_type']=='NETWORK' for c in all_cases))
        self.assertIn('192.0.2.9',self.client.get('/cases?view=all&date='+DATE).get_data(as_text=True))
        self.assertEqual(self.browser_result('users')['groups'],[])
        self.assertEqual(self.browser_result('services')['groups'],[])

    def test_profile_is_read_only_measures_phases_counts_and_coverage(self):
        import tempfile
        from pathlib import Path
        from tools.inspect_userid_web import inspect
        from .userid_web_fixtures import SECRET
        self.publish(self.rows(3));before=self.repo.source_status(self.scope)
        outer=self
        class Config:
            runtime={'database_name':outer.connection['dbname']};instance='wp02-native-test';scope=outer.scope;body={'reviewer':'synthetic'}
            def secrets(inner):return {'database':outer.connection,'web_secret':SECRET}
        with tempfile.TemporaryDirectory() as d:
            cfg=Config();cfg.data=Path(d);result=inspect(cfg,DATE,'ab0a394d')
        self.assertEqual(result['pages']['all']['reference_count']['requests'],3)
        self.assertEqual(result['pages']['attempts']['reference_count']['requests'],0)
        self.assertEqual(result['coverage']['complete_windows'],1);self.assertFalse(result['coverage']['range_fully_covered'])
        self.assertEqual(result['pages']['all']['status'],'READ_OK')
        self.assertIn('detail_fetch',[p['phase'] for p in result['pages']['all']['query_phases']])
        self.assertEqual(before,self.repo.source_status(self.scope));self.assertNotIn(UID,str(result))

    def test_raw_api_and_unknown_destination_are_independent_of_identity_and_role(self):
        from userid_product.web.explorer import UNKNOWN,behavior_view
        from userid_product.web.presentation import service_label
        self.assertEqual(service_label('Services.v2/GasBills'),'Services.v2/GasBills')
        self.publish(self.rows(6))
        rows=self.db.conn.execute('SELECT behavior_key,body FROM userid.behaviors WHERE source_scope=%s ORDER BY behavior_key',(self.scope,)).fetchall()
        samples=[]
        for n,r in enumerate(rows):
            b=r['body'];b['operation_role']='unknown'
            b['identity']['user_id']=None
            if n==0:b['observations']['attempt']=None;b['service_key']='Services.v2/GasBills';b['api']='Services.v2/GasBills'
            elif n==1:b['observations']['attempt']=None;b['service_key']=None;b['api']=None
            elif n==2:b['observations']['attempt']=None;b['state']='PENDING';b['service_key']=None;b['api']='Services.v2/GasBills'
            elif n==3:b['observations']['attempt']={'kind':'ACCESS_DENIED','requested_service':'Services.v1/WaterBills'};b['api']='Services.v1/InvoiceRegister'
            elif n==4:b['observations']['attempt']={'kind':'ACCESS_DENIED','requested_service':None};b['api']='Services.v1/InvoiceRegister'
            else:b['observations']['attempt']=None;b['service_key']='Services.v1/WaterBills';b['api']='Services.v1/WaterBills'
            self.db.conn.execute('UPDATE userid.behaviors SET body=%s WHERE source_scope=%s AND behavior_key=%s',(Json(b),self.scope,r['behavior_key']))
            samples.append((r['behavior_key'],n,behavior_view(b)))
        with self.app.extensions['userid_gateway'].session() as reader:
            result=reader.behaviors({'scope':'unknown'})
        unknown={r['behavior_key'] for r in result['items']}
        self.assertEqual(unknown,{k for k,n,b in samples if n in (1,4)})
        self.assertIsNone(samples[3][2]['executed_service']);self.assertEqual(samples[3][2]['requested_service'],'Services.v1/WaterBills')

    def test_filter_indexes_are_explicit_concurrent_idempotent_and_preserve_counts(self):
        from userid_product.web.indexes import prepare_filters
        self.publish(self.rows(4))
        args=dict(expected_database=self.connection['dbname'],instance_id='wp02-native-test')
        plan=prepare_filters(self.connection,**args)
        self.assertFalse(plan['database_mutated'])
        result=prepare_filters(self.connection,apply=True,**args)
        self.assertEqual(result['status'],'BEHAVIOR_FILTER_INDEXES_READY')
        self.assertEqual(prepare_filters(self.connection,apply=True,**args)['status'],'BEHAVIOR_FILTER_INDEXES_READY')
        with self.app.extensions['userid_gateway'].session() as reader:
            self.assertEqual(reader.behaviors({'scope':'unknown'})['items'],[])
            self.assertEqual(reader.behaviors({'scope':'attempts'})['items'],[])

    def test_empty_covered_and_uncovered_intervals_have_distinct_messages(self):
        self.publish(self.rows(1))
        # Exactly one complete five-minute interval, with a nonmatching UserID.
        from compact_behavior.extract import iso
        from datetime import datetime
        from zoneinfo import ZoneInfo
        fmt=lambda at:datetime.fromtimestamp(at/1e9,ZoneInfo('Asia/Tehran')).strftime('%Y-%m-%dT%H:%M:%S')
        covered=self.client.get('/',query_string={'from':fmt(T),'to':fmt(T+FIVE),'user_id':'81','scope':'all'})
        self.assertEqual(covered.status_code,200)
        self.assertIn('صفر درخواست',covered.get_data(as_text=True))
        uncovered=self.client.get('/',query_string={'from':fmt(T+FIVE),'to':fmt(T+2*FIVE),'scope':'all'})
        self.assertIn('بازه فاقد پوشش',uncovered.get_data(as_text=True))

    def test_sparse_filter_plan_and_reference_counts_on_large_and_empty_days(self):
        import json,os,time
        from pathlib import Path
        from userid_product.web.indexes import prepare_filters,FILTER_INDEXES
        from tools.inspect_userid_web import reduced_plan
        self.publish(self.rows(1))
        body=self.db.conn.execute('SELECT body FROM userid.behaviors WHERE source_scope=%s',(self.scope,)).fetchone()['body']
        # Synthetic relational load; detector/evidence truth is covered by the
        # extraction fixtures above, rather than fabricated by these SQL rows.
        self.db.conn.execute("""INSERT INTO userid.requests SELECT %s,md5('load-'||i),md5('load-'||i)||md5('key-'||i),
            NULL,'synthetic','synthetic',1,%s,%s,%s,'SEALED' FROM generate_series(1,50000) i""",(self.scope,T,T,T+FIVE))
        self.db.conn.execute("""INSERT INTO userid.behaviors SELECT %s,md5('load-'||i)||md5('key-'||i),
            (CASE WHEN i%%10000=0 THEN jsonb_set(%s::jsonb,'{observations,attempt}',
                '{"kind":"ACCESS_DENIED","requested_service":"Services.v1/WaterBills"}'::jsonb)
             WHEN i%%10000=1 THEN jsonb_set(jsonb_set(%s::jsonb,'{api}','null'),'{service_key}','null')
             ELSE %s::jsonb END)::json,NULL,%s+i FROM generate_series(1,50000) i""",(self.scope,Json(body),Json(body),Json(body),T))
        # Only the disposable test database's optional indexes are replaced.
        for name in FILTER_INDEXES:self.db.conn.execute('DROP INDEX IF EXISTS userid.'+name)
        self.db.conn.execute('ANALYZE userid.requests');self.db.conn.execute('ANALYZE userid.behaviors')
        report={}
        def measure():
            values={}
            for selection in ('all','attempts','unknown'):
                for day in (DATE,'2026-11-29'):
                    captured=[]
                    with self.app.extensions['userid_gateway'].session() as reader:
                        original=reader.many
                        def many(sql,args=()):
                            if 'FROM userid.requests r JOIN userid.behaviors b' in sql:captured.append((sql,args))
                            return original(sql,args)
                        reader.many=many
                        began=time.monotonic()
                        result=reader.behaviors({'scope':selection,'from':day+'T00:00:00','to':('2026-11-29' if day==DATE else '2026-11-30')+'T00:00:00'})
                        seconds=time.monotonic()-began
                    query,args=captured[0]
                    raw=self.db.conn.execute('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+query,args).fetchone()['QUERY PLAN'][0]
                    countsql='SELECT count(*) AS n '+query.rsplit(' ORDER BY ',1)[0].split('FROM userid.requests r',1)[1]
                    countsql=countsql.replace('SELECT count(*) AS n ','SELECT count(*) AS n FROM userid.requests r ',1)
                    count=self.db.conn.execute(countsql,args[:-1]).fetchone()['n']
                    values[selection+':'+day]=dict(seconds=seconds,count=count,displayed=len(result['items']),plan=reduced_plan(raw))
            return values
        report['before']=measure()
        prepare_filters(self.connection,expected_database=self.connection['dbname'],instance_id='wp02-native-test',apply=True)
        report['after']=measure()
        path=os.environ.get('P24_USERID_QUERY_REPORT')
        if path:
            dest=Path(path);dest.parent.mkdir(parents=True,exist_ok=True)
            dest.write_text(json.dumps(dict(synthetic_only=True,rows=50001,**report),indent=2))
        for label,before in report['before'].items():self.assertEqual(before['count'],report['after'][label]['count'])
        self.assertEqual(report['after']['attempts:'+DATE]['count'],5)
        self.assertEqual(report['after']['unknown:'+DATE]['count'],5)
        self.assertEqual(report['after']['all:'+DATE]['count'],50001)
        for selection,name in [('attempts','userid_web_attempts'),('unknown','userid_web_unknown_destination')]:
            self.assertTrue(any(n.get('Index Name')==name for n in report['after'][selection+':'+DATE]['plan']['nodes']),selection+json.dumps(report['after'][selection+':'+DATE])+str(self.db.conn.execute("SELECT indexname,indexdef FROM pg_indexes WHERE schemaname='userid' AND indexname LIKE 'userid_web_%'").fetchall()))
