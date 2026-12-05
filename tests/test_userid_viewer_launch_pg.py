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

    def test_group_query_reads_eligibility_once_on_five_thousand_relational_cases(self):
        """SQL load fixture tests reader equivalence, not detector accuracy."""
        import ast,os,subprocess,time
        from copy import deepcopy
        from psycopg.types.json import Json
        import userid_product.web.case_browser as module
        from userid_product.web.query import filters
        from .userid_web_fixtures import DATE
        self.seed();f=deepcopy(self.finding)
        # The persisted read-model fixtures are synthetic; their requests are
        # not presented as independently labelled anomalies.
        self.db.conn.execute("""INSERT INTO userid.case_index
            SELECT %s,md5('case'||i)||md5('case-key'||i),%s,'ACTOR',md5('actor'||i)||md5('actor-key'||i),
              md5('actor'||i)||md5('actor-key'||i),%s,1,1,1,0,0,'ACTIVE',%s,
              json_build_object('status','VALID','kind','UNDETERMINED','user_id',(100000+i)::text,
              'actor_key',md5('actor'||i)||md5('actor-key'||i)),ARRAY['Services.v1/Synthetic'||(i%%80)::text],%s
            FROM generate_series(1,5000) i""",(self.scope,self.at,self.config.model_version,Json({k:f[k] for k in module.PREVIEW}),int(f['analyzed_at_ns'])))
        self.db.conn.execute("""INSERT INTO userid.findings SELECT %s,md5('finding'||i)||md5('finding-key'||i),%s,1,'synthetic',
            ( %s::jsonb || jsonb_build_object('finding_key',md5('finding'||i)||md5('finding-key'||i),
                'actor_key',md5('actor'||i)||md5('actor-key'||i),'entity_key',md5('actor'||i)||md5('actor-key'||i),
                'dimension','Services.v1/Synthetic'||(i%%80)::text||'::WaterBillID'))::json,true
            FROM generate_series(1,5000) i""",(self.scope,self.at,Json(f)))
        self.db.conn.execute("""INSERT INTO userid.case_findings SELECT %s,md5('case'||i)||md5('case-key'||i),
            md5('finding'||i)||md5('finding-key'||i) FROM generate_series(1,5000) i""",(self.scope,))
        old_ref=os.environ.get('P24_OLD_CASES_REF','e5c7d9519896cd56ecbaeca69a66e785de72cf7a')
        source=subprocess.check_output(['git','show',old_ref+':userid_product/web/case_browser.py'],text=True)
        method=next(n for c in ast.parse(source).body if isinstance(c,ast.ClassDef) for n in c.body if isinstance(n,ast.FunctionDef) and n.name=='case_browser')
        namespace=dict(module.__dict__);exec(compile(ast.Module(body=[method],type_ignores=[]),'frozen-e5-cases','exec'),namespace)
        old=namespace['case_browser'];q=filters({'date':DATE,'state':'ALL'},self.scope);report={}
        for view in ('services','users','all'):
            for version in ('before','after'):
                with self.app.extensions['userid_gateway'].session() as reader:
                    # The frozen broken reader is a diagnostic comparator. It
                    # may exceed the page deadline this repair addresses;
                    # allow a bounded baseline measurement without changing
                    # the repaired reader's normal three-second page budget.
                    if version=='before':reader.deadline=time.monotonic()+20
                    else:self.assertEqual(reader.config.read_budget_ms,3000)
                    count=[];many=reader.many
                    def measured(sql,args=()):
                        if 'WITH candidates AS' in sql or 'WITH eligible AS' in sql:count.append(1)
                        return many(sql,args)
                    reader.many=measured;began=time.monotonic()
                    result=old(reader,q,view) if version=='before' else reader.case_browser(q,view)
                    elapsed=time.monotonic()-began
                signature=[(g['group_key'],g['cases'],[c['case_key'] for c in g['items']]) for g in result['groups']]
                if version=='before':expected=signature
                else:self.assertEqual(signature,expected);self.assertEqual(len(count),1)
                report[view+':'+version]=dict(seconds=elapsed,eligibility_queries=len(count))
        print(__import__('json').dumps(dict(synthetic_cases=5000,read_equivalence=True,measurements=report)),flush=True)
