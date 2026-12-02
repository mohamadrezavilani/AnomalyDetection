"""Portable HTTP boundary tests; no PostgreSQL or service starts on import."""
from copy import deepcopy
from contextlib import contextmanager
import json
import unittest
from contracts.userid.http import validate_reply,API_VERSION,SCHEMA
from contracts.userid.http import ROOT as HTTP_ROOT
from contracts.userid.validate import ContractViolation
from userid_product.web import create_app
from userid_product.web.config import WebConfig,WebError
from userid_product.web.query import Cursors,filters,revision
from userid_product.web.repository import freshness
from userid_product.web.explorer import behavior_filters,behavior_view


class HTTPBoundary(unittest.TestCase):
    def setUp(self):
        self.config=WebConfig("p24_userid_test_http","synthetic-test","p24:synthetic")
        self.app=create_app(self.config,{},secret_key="x"*32,gateway=object());self.client=self.app.test_client()

    def test_factory_and_health_open_no_connection(self):
        self.assertEqual(self.client.get("/healthz").status_code,200)
        self.assertEqual(self.client.get("/healthz").headers["Cache-Control"],"no-store")

    def test_review_context_has_explicit_operator_and_valid_envelope(self):
        value=self.client.get("/api/v1/review-context").get_json();validate_reply(value)
        self.assertEqual(value["data"]["reviewer"],"operator")
        self.assertEqual(value["data"]["csrf_token"],self.client.get("/api/v1/review-context").get_json()["data"]["csrf_token"])

    def test_csrf_and_duplicate_json_rejected_before_database(self):
        path="/api/v1/cases/"+"a"*64+"/feedback"
        self.assertEqual(self.client.post(path,json={}).status_code,403)
        token=self.client.get("/api/v1/review-context").get_json()["data"]["csrf_token"]
        for raw in ('{"note":1,"note":2}','{"note":NaN}','{"note":Infinity}'):
            result=self.client.post(path,data=raw,content_type="application/json",headers={"X-CSRF-Token":token})
            self.assertEqual(result.status_code,400);validate_reply(result.get_json())

    def test_query_unknown_and_repeated_rejected(self):
        for path in ("/api/v1/cases?days=1&days=2","/api/v1/cases?offset=10","/api/v1/status?x=1"):
            self.assertEqual(self.client.get(path).status_code,400)

    def test_exact_int64_userid_boundary(self):
        q=filters({"date":"2026-11-28","user_id":"9223372036854775807"},"p24:synthetic")
        self.assertEqual(q.user_id,"9223372036854775807");self.assertEqual(len(q.actor_key),64)
        for uid in ("9223372036854775808","01","0","-1","1.0","1e2"," 12","۱۲"):
            with self.assertRaises(WebError):filters({"user_id":uid},"p24:synthetic")

    def test_date_and_revision_boundaries(self):
        for args in ({"date":"2026-11-31"},{"date":"2026-1-1"},{"days":"31"},{"days":"0"},{"days":"01"}):
            with self.assertRaises(WebError):filters(args,"p24:synthetic")
        q=filters({"date":"2026-11-28"},"p24:synthetic")
        self.assertEqual(int(q.end_ns)-int(q.start_ns),86_400_000_000_000)
        for value in ("0",1,"2147483648","1.0"):
            with self.assertRaises(WebError):revision(value)

    def test_cursor_tamper_context_and_large_string_preserved(self):
        cursors=Cursors(b"x"*32);ctx={"epoch":"123","scope":"p24:synthetic"}
        value=cursors.encode(ctx,["1795860000000000000","a"*64])
        self.assertEqual(cursors.decode(value,ctx)[0],"1795860000000000000")
        with self.assertRaises(WebError):cursors.decode(value[:-3]+"abc",ctx)
        with self.assertRaises(WebError) as caught:cursors.decode(value,{**ctx,"epoch":"124"})
        self.assertEqual(caught.exception.status,409)

    def test_freshness_uses_window_pin_not_global_source_epoch(self):
        row=dict(analyzed_source_revision=2,window_revision=2,dirty_version=7,acked_version=7,
            analyzed_model=self.config.model_version,analyzed_summary=self.config.summary_version,source_epoch="different")
        self.assertEqual(freshness(row,self.config),"FRESH")
        row["dirty_version"]=8;self.assertEqual(freshness(row,self.config),"SOURCE_DIRTY")

    def test_secret_and_budget_guards(self):
        with self.assertRaises(ValueError):create_app(self.config,{},secret_key="short")
        with self.assertRaises(ValueError):WebConfig("compact","instance","p24:synthetic")
        with self.assertRaises(ValueError):WebConfig("p24_userid_test_http","instance","p24:synthetic",page_size=51)

    def test_http_contract_rejects_extra_fields(self):
        value=dict(api_version=API_VERSION,kind="error",source_scope="p24:synthetic",data=dict(code="EXAMPLE",reference="1234abcd",message="synthetic"),next_cursor=None)
        validate_reply(value)
        value["surprise"]=True
        with self.assertRaises(ContractViolation):validate_reply(value)

    def test_sanitized_failure_has_no_internal_exception_or_sql(self):
        class Backend:
            @contextmanager
            def session(self):raise RuntimeError("password=private SELECT secret");yield
        app=create_app(self.config,{},secret_key="x"*32,gateway=Backend())
        for path in ("/api/v1/status","/readiness"):
            result=app.test_client().get(path);self.assertEqual(result.status_code,500)
            self.assertNotIn(b"password",result.data);self.assertNotIn(b"SELECT",result.data)

    def test_all_templates_compile(self):
        for name in self.app.jinja_env.list_templates():self.app.jinja_env.get_template(name)

    def test_optional_raw_subject_requires_exact_reviewed_path_and_typed_hash(self):
        from userid_product.web.witnesses import subjects
        from compact_behavior.inquiry import token
        finding={"dimension":"Services.v1/WaterBills::WaterBillID"}
        for raw in ("0001",9223372036854775807):
            behavior={"service_key":"Services.v1/WaterBills","features":{"input":{"basis":"PUBLIC_API","data":{
                "inquiry_subjects_v1":{"WaterBillID":token(raw)},"feature_snapshot":{"targets":{
                    "Parameters.Identifier":[{"value":raw}],"Other.Identifier":[{"value":"unrelated"}]}}}}}}
            self.assertEqual(subjects(finding,behavior),[raw])
            behavior["features"]["input"]["data"]["inquiry_subjects_v1"]["WaterBillID"]=token("different")
            self.assertEqual(subjects(finding,behavior),[])

    def test_all_nine_http_examples_and_cross_scope_pin_mutations(self):
        samples=json.loads((HTTP_ROOT/"examples.json").read_text(encoding="utf-8"))
        self.assertEqual(len(samples),9)
        for value in samples.values():validate_reply(value)
        for name in ("case_detail","behavior","witnesses"):
            value=deepcopy(samples[name]);value["source_scope"]="p24:other"
            with self.assertRaises(ContractViolation):validate_reply(value)
        value=deepcopy(samples["witnesses"]);value["data"]["items"][0]["pinned_revision"]+=1
        with self.assertRaises(ContractViolation):validate_reply(value)

    def test_timing_extension_keeps_legacy_status_valid_and_requires_complete_new_metrics(self):
        value=json.loads((HTTP_ROOT/'examples.json').read_text(encoding='utf-8'))['status']
        validate_reply(value)
        legacy=deepcopy(value)
        for key in ('first_analysis','current_analysis','latest_analysis'):legacy['data']['telemetry'].pop(key)
        validate_reply(legacy)
        broken=deepcopy(value);broken['data']['telemetry']['current_analysis']['samples']=-1
        with self.assertRaises(ContractViolation):validate_reply(broken)
        broken=deepcopy(value);broken['data']['telemetry']['current_analysis'].pop('unmeasured_windows')
        with self.assertRaises(ContractViolation):validate_reply(broken)


class ExplorerBoundary(unittest.TestCase):
    def test_exact_identifiers_and_tehran_defaults_use_data_date(self):
        from .userid_storage_fixtures import T
        q=behavior_filters({'user_id':'9223372036854775807','ip':'2001:0db8::1'},'p24:synthetic',T)
        self.assertEqual(q.user_id,'9223372036854775807')
        self.assertEqual(q.ip,'2001:db8::1');self.assertEqual(q.start,'2026-11-28T00:00:00')
        self.assertEqual(int(q.end_ns)-int(q.start_ns),86400_000_000_000)
        rid='12345678-1234-1234-1234-123456789abc'
        q=behavior_filters({'request_id':rid},'p24:synthetic',T)
        self.assertEqual(q.request_id,rid.replace('-',''));self.assertEqual(q.start_ns,'')

    def test_explorer_rejects_unbounded_or_ambiguous_search(self):
        from .userid_storage_fixtures import T
        for args in ({'user_id':'9223372036854775808'},{'user_id':'01'},{'ip':'private'},{'request_id':"' OR 1=1"},
                     {'from':'2026-01-01T00:00','to':'2026-03-01T00:00'},
                     {'from':'2026-11-28T00:00','to':'2026-11-28T00:00'},
                     {'from':'2026-11-28T00:00Z'},{'scope':'session'}):
            with self.subTest(args=args),self.assertRaises(WebError):behavior_filters(args,'p24:synthetic',T)

    def test_attempt_role_uses_actual_requested_service(self):
        b={'identity':{'user_id':None},'service_key':None,'observations':{
            'attempt':{'kind':'ACCESS_DENIED','requested_service':'Services.v1/WaterBills'},
            'request_context':{'values':{'ip':[{'value':'192.0.2.1'}]},'limited':['ip']}}}
        row=behavior_view(b)
        self.assertEqual(row['service'],'Services.v1/WaterBills')
        self.assertEqual(row['role'],'attempts');self.assertEqual(row['ips'],['192.0.2.1'])

    def test_existing_bookmarks_redirect_and_unknown_queries_still_fail(self):
        config=WebConfig('p24_userid_test_http','synthetic-test','p24:synthetic')
        app=create_app(config,{},secret_key='x'*32,gateway=object());client=app.test_client()
        for path in ('/?date=2026-11-28&days=7','/incidents?tab=cases&date=2026-11-28'):
            response=client.get(path);self.assertEqual(response.status_code,302)
            self.assertTrue(response.location.startswith('/cases?'))
        self.assertEqual(client.get('/?session_id=123').status_code,400)
        self.assertEqual(client.get('/?user_id=12&user_id=13').status_code,400)
