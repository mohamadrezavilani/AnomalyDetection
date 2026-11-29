"""Synthetic WP04 fixtures, produced through extraction and WP03 analysis."""
from dataclasses import replace
import os
import uuid
from psycopg.conninfo import conninfo_to_dict
from userid_product.analysis.runner import run_one
from userid_product.storage import Database,Repository
from userid_product.storage.protocol import FIVE
from userid_product.web import create_app
from userid_product.web.config import WebConfig
from .userid_storage_fixtures import T,SEEN,batch,hit

UID="9223372036854775807"
DATE="2026-11-28"
SECRET="synthetic-wp04-test-secret-at-least-32-bytes"


class WebFixture:
    @classmethod
    def setUpClass(cls):
        dsn=os.environ.get("P24_USERID_TEST_DSN")
        if not dsn:raise RuntimeError("P24_USERID_TEST_DSN_REQUIRED_NO_SKIP")
        cls.connection=conninfo_to_dict(dsn)
        if not cls.connection["dbname"].startswith("p24_userid_test_"):raise RuntimeError("ISOLATED_TEST_DATABASE_REQUIRED")
        db=Database(cls.connection,expected_database=cls.connection["dbname"],instance_id="wp02-native-test",bootstrap=True)
        db.migrate();db.close()

    def setUp(self):
        self.db=Database(self.connection,expected_database=self.connection["dbname"],instance_id="wp02-native-test")
        self.repo=Repository(self.db);self.scope="p24:web:"+uuid.uuid4().hex
        self.repo.create_source(self.scope,str(T))
        self.config=WebConfig(self.connection["dbname"],"wp02-native-test",self.scope,reviewer="synthetic-operator")
        self.app=self.make_app();self.client=self.app.test_client()

    def tearDown(self):self.db.close()

    def make_app(self,**changes):
        return create_app(replace(self.config,**changes),self.connection,secret_key=SECRET)

    def rows(self,count=12,*,start=T,unique=False,uid=UID,first=1):
        rows=[]
        for n in range(count):
            rid=first+n;value=("000"+str(n)) if unique else "synthetic-bill"
            rows += [hit(uid,rid=rid,doc=f"{rid}-root",start=start),
                     hit(uid,rid=rid,doc=f"{rid}-input",start=start,message='Input:{"Parameters":{"Identifier":"'+value+'"}}')]
        return rows

    def publish(self,rows,*,start=T):
        cert,extracted=batch(self.scope,rows,start=start,seen=str(max(int(SEEN),start+FIVE)))
        return self.repo.publish(cert,extracted,expected_publication_epoch=self.repo.source_status(self.scope)["publication_epoch"])

    def warm(self):
        for w in range(12):
            at=T+w*FIVE;self.publish(self.rows(start=at,first=1+w*100),start=at)
            assert run_one(self.repo,self.scope)["status"]=="ANALYSIS_COMMITTED"

    def seed(self):
        self.warm();self.at=T+12*FIVE;self.final_rows=self.rows(30,start=self.at,unique=True,first=2000)
        self.publish(self.final_rows,start=self.at);run_one(self.repo,self.scope)
        data=self.client.get("/api/v1/cases",query_string=dict(date=DATE,state="ALL",user_id=UID)).get_json()
        self.case_key=data["data"]["items"][0]["case_key"]
        detail=self.client.get("/api/v1/cases/"+self.case_key).get_json()["data"]
        self.finding=next(i["finding"] for i in detail["findings"] if i["finding"]["method"]=="target_diversity")
        return detail

    def payload(self,**changes):
        d=self.client.get("/api/v1/cases/"+self.case_key).get_json()["data"]
        return dict(finding_key=self.finding["finding_key"],finding_revision=self.finding["finding_revision"],
            case_revision=d["case"]["revision"],verdict="CONFIRMED",note="synthetic review",submission_id=uuid.uuid4().hex,**changes)

    def post(self,payload,client=None):
        client=client or self.client
        token=client.get("/api/v1/review-context").get_json()["data"]["csrf_token"]
        return client.post("/api/v1/cases/"+self.case_key+"/feedback",json=payload,headers={"X-CSRF-Token":token})

    def witness_url(self):
        return f'/api/v1/cases/{self.case_key}/findings/{self.finding["finding_key"]}/witnesses?revision={self.finding["finding_revision"]}'
