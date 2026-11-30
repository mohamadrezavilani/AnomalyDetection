"""Independent acceptance regressions for the remaining R04–R17 repair scope."""
from copy import deepcopy
from dataclasses import replace
import csv
import json
import os
from pathlib import Path
import subprocess
import sys
import unittest

from contracts.userid.validate import validate_record
from userid_product.analysis import Policy
from userid_product.analysis.engine import evaluate, _timing, _sequence
from userid_product.analysis.summary import build
from userid_product.storage.analysis import ReadBudget
from userid_product.storage import StorageError
from .userid_analysis_fixtures import behavior, work, reference, history
from .userid_storage_fixtures import T,FIVE
from .userid_rolling_coverage import RollingCoverageOracles


class CompletionOracles(unittest.TestCase):
    def test_recheck_rolling_diversity_witnesses_represent_the_distinct_targets(self):
        prior=[behavior(80000+n,start=self.at,offset=FIVE-10_000_000_000,
            target='same' if n<64 else 'other-'+str(n)) for n in range(74)]
        current=[behavior(90000,start=self.at+FIVE,target='new')]
        previous=reference(prior,start=self.at)
        _,seen=self.run_case(current,at=self.at+FIVE,refs=self.refs+[previous])
        decision=next(d for d in seen if d['method']=='target_diversity' and d['details']['horizon_windows']==2)
        self.assertEqual((decision['status'],decision['observed']),('ANOMALY',12))
        by_key={b['behavior_key']:b for b in prior+current}
        tokens={by_key[w['behavior_key']]['features']['input']['data']['inquiry_subjects_v1']['WaterBillID'] for w in decision['witnesses']}
        self.assertEqual(len(tokens),12)

    def test_recheck_operation_counts_contract_rejects_inconsistent_case_explanations(self):
        from contracts.userid.validate import ROOT
        value=json.loads((ROOT/'repair-examples.json').read_text())['mixed_target_operations']
        validate_record(value)
        for field,n in (('requests',1),('reported_success',2),('access_denied',10)):
            changed=deepcopy(value);changed['details']['operation_counts'][field]=n
            with self.assertRaisesRegex(ValueError,'target_operation_counts_invalid'):validate_record(changed)
        changed=deepcopy(value);changed['details']['service_role']='EXECUTED'
        with self.assertRaisesRegex(ValueError,'target_operation_role_mismatch'):validate_record(changed)

    @classmethod
    def setUpClass(cls):
        cls.refs=history(actors=4)
        cls.at=T+12*FIVE

    def run_case(self,bodies,*,refs=None,at=None,policy=Policy(),quarantined=0,records=None):
        observed=[]
        snapshot=replace(work(bodies,start=self.at if at is None else at,refs=self.refs if refs is None else refs,policy=policy),
            quarantined_records=quarantined,source_window=dict(complete=True,source_records=len(bodies) if records is None else records))
        result=evaluate(snapshot,policy,observe=observed.append)
        return result,observed

    def get(self,decisions,method,**matching):
        return [d for d in decisions if d['method']==method and all(d[k]==v for k,v in matching.items())]

    def missing_identity(self,b):
        b['identity'].update(status='MISSING',kind='UNDETERMINED',user_id=None,actor_key=None,
            identity_as_of_ns=None,candidate_user_ids=[],evidence=[],kind_evidence=[])
        b['features'].update(actor_eligible=False,account_eligible=False)
        return b

    def test_review_shared_target_requires_identity_known_at_operation(self):
        bodies=[behavior(n+1,str(100+n),start=self.at) for n in range(12)]
        for body in bodies[1:]:
            body['identity']['identity_as_of_ns']=str(int(body['occurred_at_ns'])+2_000_000_000)
        _,decisions=self.run_case(bodies)
        result=self.get(decisions,'shared_targets')[0]
        self.assertEqual(result['status'],'INSUFFICIENT_DATA')
        self.assertEqual((result['details']['coverage_eligible'],result['details']['coverage_total']),(1,12))

    def test_review_repeated_target_witnesses_prove_the_maximum_token(self):
        from compact_behavior.extract import digest
        bodies=sorted([behavior(n+1,start=self.at) for n in range(104)],key=lambda b:b['behavior_key'])
        for n,body in enumerate(bodies):
            body['features']['input']['data']['inquiry_subjects_v1']['WaterBillID']=digest(str(n) if n<64 else 'repeated-bill')
        _,decisions=self.run_case(bodies)
        result=[d for d in self.get(decisions,'repeated_target') if d['details']['horizon_windows']==1][0]
        self.assertEqual((result['status'],result['observed']),('ANOMALY',40))
        expected={b['behavior_key'] for b in bodies[64:]}
        self.assertTrue(result['witnesses'])
        self.assertTrue(all(w['behavior_key'] in expected for w in result['witnesses']))

    def test_review_boundary_signal_requires_actual_five_minute_span(self):
        policy=replace(Policy(),minimum_windows=3,minimum_samples=1,minimum_current=1,horizons=(2,))
        refs=[reference([behavior(w+1,start=T+w*FIVE)],start=T+w*FIVE,policy=policy) for w in range(6)]
        previous=[behavior(100+n,start=T+6*FIVE,offset=(1+n*60)*1_000_000_000,target=str(n)) for n in range(5)]
        refs.append(reference(previous,start=T+6*FIVE,policy=policy))
        current=[behavior(200+n,start=T+7*FIVE,offset=(58+n*60)*1_000_000_000,target=str(n+5)) for n in range(5)]
        _,decisions=self.run_case(current,refs=refs,at=T+7*FIVE,policy=policy)
        result=[d for d in self.get(decisions,'target_diversity') if d['details']['horizon_windows']==2][0]
        self.assertLessEqual(result['observed'],5)
        self.assertNotEqual(result['status'],'ANOMALY')

    def test_r04_all_missing_identity_is_unknown_population_but_known_service_volume(self):
        bodies=[self.missing_identity(behavior(n+1,start=self.at)) for n in range(36)]
        for b in bodies:validate_record(b)
        result,ds=self.run_case(bodies)
        for method in ('actor_population','service_population'):
            self.assertTrue(all(d['status']=='INSUFFICIENT_DATA' for d in self.get(ds,method)))
        self.assertEqual(self.get(ds,'service_rate')[0]['observed'],36)
        self.assertEqual(result.summary['coverage']['identified_service_requests'],0)
        for b in bodies:
            b['features']['service_eligible']=False;b['operation_role']='user_management'
        _,management=self.run_case(bodies)
        self.assertEqual(self.get(management,'service_population')[0]['status'],'INSUFFICIENT_DATA')

    def test_r04_empty_quarantined_and_identity_missing_are_distinct(self):
        _,empty=self.run_case([],records=0)
        dropped=self.get(empty,'service_rate')[0]
        self.assertEqual(dropped['status'],'ANOMALY')
        self.assertEqual(dropped['witnesses'],[])
        self.assertIn('coverage_evidence',dropped['details'])
        result,quarantine=self.run_case([],records=36,quarantined=36)
        self.assertFalse(result.summary['source_complete'])
        self.assertFalse(any(d['status'] in ('NORMAL','ANOMALY') for d in quarantine))
        self.assertEqual(result.summary['coverage']['quarantined_records'],36)

    def test_r04_shared_target_coverage_is_the_intersection_of_identity_and_target(self):
        policy=replace(Policy(),coverage=.8)
        bodies=[behavior(n+1,str(12+n%4),start=self.at) for n in range(20)]
        for n in (16,17):self.missing_identity(bodies[n])
        for n in (18,19):bodies[n]['features']['input']['eligibility']['targets']=False
        _,ds=self.run_case(bodies,policy=policy,refs=history(actors=4,policy=policy))
        d=self.get(ds,'shared_targets')[0]
        self.assertEqual((d['details']['coverage_total'],d['details']['coverage_eligible']),(20,16))

    def test_r05_water_target_never_uses_electricity_witnesses(self):
        bodies=[behavior(n+1,start=self.at,service='Services.v1/ElectricityBills') for n in range(4)]
        bodies += [behavior(20+n,start=self.at,target=str(n)) for n in range(10)]
        _,ds=self.run_case(bodies)
        water=self.get(ds,'target_diversity',dimension='Services.v1/WaterBills::WaterBillID')[0]
        self.assertEqual((water['status'],water['observed']),('ANOMALY',10))
        effective={b['behavior_key'] for b in bodies[4:]}
        self.assertTrue(water['witnesses'])
        self.assertTrue(all(w['behavior_key'] in effective for w in water['witnesses']))
        self.assertEqual(water['details']['unit'],'targets')

    def test_r06_every_service_is_evaluated_and_subject_is_excluded_from_peers(self):
        bodies=[behavior(n+1,start=self.at,service='Services.v1/ElectricityBills') for n in range(80)]
        bodies += [behavior(100+n,start=self.at) for n in range(30)]
        _,ds=self.run_case(bodies)
        water=self.get(ds,'peer_actor_rate',dimension='Services.v1/WaterBills')[0]
        self.assertEqual(water['status'],'ANOMALY')
        self.assertEqual(water['details']['reference_counts']['actors'],3)
        _,ds=self.run_case([behavior(start=self.at)],refs=history(actors=1))
        one=self.get(ds,'peer_actor_rate')[0]
        self.assertEqual(one['status'],'INSUFFICIENT_DATA')
        self.assertEqual(one['details']['reference_counts']['actors'],0)

    def rolling(self,*,repeat=False,previous_user='12'):
        policy=replace(Policy(),minimum_windows=3,minimum_samples=1,minimum_current=1,horizons=(2,))
        refs=[reference([behavior(w+1,start=T+w*FIVE)],start=T+w*FIVE,policy=policy) for w in range(6)]
        previous=[behavior(100+n,previous_user,start=T+6*FIVE,offset=FIVE-(5-n)*1_000_000_000,target='same' if repeat else str(n)) for n in range(5)]
        refs.append(reference(previous,start=T+6*FIVE,policy=policy))
        current=[behavior(200+n,start=T+7*FIVE,offset=(n+1)*1_000_000_000,target='same' if repeat else str(5+n)) for n in range(5)]
        return self.run_case(current,refs=refs,at=T+7*FIVE,policy=policy)

    def test_r07_five_plus_five_targets_across_boundary_form_one_current_signal(self):
        _,ds=self.rolling()
        result=[d for d in self.get(ds,'target_diversity') if d['details']['horizon_windows']==2][0]
        self.assertEqual((result['status'],result['observed']),('ANOMALY',10))
        self.assertEqual(len(result['witnesses']),10)
        self.assertEqual(result['reference']['windows'],6)
        self.assertEqual(result['details']['reference_counts']['periods'],3)

    def test_r07_repeated_target_and_distinct_user_boundaries_are_separate(self):
        _,ds=self.rolling(repeat=True)
        repeats=[d for d in self.get(ds,'repeated_target') if d['details']['horizon_windows']==2][0]
        diversity=[d for d in self.get(ds,'target_diversity') if d['details']['horizon_windows']==2][0]
        self.assertEqual((repeats['status'],repeats['observed']),('ANOMALY',10))
        self.assertEqual(diversity['observed'],1)
        _,ds=self.rolling(previous_user='99')
        other=[d for d in self.get(ds,'target_diversity') if d['details']['horizon_windows']==2][0]
        self.assertEqual(other['observed'],5)
        self.assertNotEqual(other['status'],'ANOMALY')

    def test_r07_destination_only_refusal_cannot_fabricate_targets_and_verified_input_is_retained(self):
        from .test_userid_extraction import extracted,hit
        from userid_product.extraction import materialize
        root=hit("12",path="Services.v1/InvoiceRegister",message="POST https://example.test/api HTTP/1.1 (G00010 | UserAccessObjectsDoesNotContainAccessObject)")
        action=hit("12",doc="action",path="DBPath.pishkhan24.application.ud_prc_userSessionHasAccess",message="(SQL Parameters: @action=v1/WaterBills)")
        empty=materialize(extracted(root,action))
        self.assertEqual(empty["observations"]["attempt"]["requested_service"],"Services.v1/WaterBills")
        self.assertFalse(empty["features"]["input"]["eligibility"]["targets"])
        body=materialize(extracted(root,action,hit("12",doc="input",path="Services.v1/InvoiceRegister",message='Input:{"Parameters":{"Identifier":"000123"}}')))
        validate_record(body)
        from contracts.userid.validate import ContractViolation
        forged=deepcopy(body);forged["observations"]["attempt"]=None
        with self.assertRaisesRegex(ContractViolation,"requested_input_requires_typed_destination"):validate_record(forged)
        self.assertEqual(body["features"]["input"]["basis"],"REQUESTED_DISPATCH")
        self.assertFalse(body["features"]["service_eligible"])
        snapshot=replace(work([body],start=T),source_scope=body["source_scope"])
        summary=build(snapshot,Policy())
        target=next(iter(summary.entities.values()))["targets"]["Services.v1/WaterBills::WaterBillID"]
        self.assertEqual((target["covered"],target["attempt_requests"]),(1,1))
        from userid_product.web.witnesses import subjects
        finding=dict(dimension="Services.v1/WaterBills::WaterBillID")
        self.assertEqual(subjects(finding,body),["000123"])

    def test_r08_timing_counts_only_profiles_with_required_gaps_and_span(self):
        refs=deepcopy(self.refs)
        for ref in refs:
            for x in ref['summary']['actor_scalars']:x['timing']=dict(gaps=30,span=10,cv=.5,median=1)
        for x in refs[0]['summary']['actor_scalars']:x['timing']['span']=90
        row=next(iter(build(work([behavior(start=self.at)],start=self.at),Policy()).entities.values()))
        row['timing']=dict(gaps=30,span=90,cv=.1,median=1)
        calls=[]
        _timing(row,refs,Policy(),lambda *args,**kw:calls.append(kw))
        self.assertEqual(calls[0]['windows'],1)
        self.assertEqual(calls[0]['reference_counts']['read_windows'],12)

    def test_r08_sequence_counts_only_actual_training_and_calibration_windows(self):
        refs=deepcopy(self.refs)
        for ref in refs:ref['summary'].update(sequence_pool={},sequence_profiles=[],sequence_limited=False)
        refs[0]['summary']['sequence_pool']={'transition':1000}
        refs[-1]['summary']['sequence_profiles']=[{'transition':4}]
        row=next(iter(build(work([behavior(start=self.at)],start=self.at),Policy()).entities.values()))
        calls=[]
        _sequence(row,refs,Policy(),lambda *args,**kw:calls.append(kw),str(self.at))
        self.assertEqual(calls[0]['windows'],2)
        self.assertEqual(calls[0]['reference_counts']['training_windows'],1)
        self.assertEqual(calls[0]['reference_counts']['calibration_windows'],1)

    def test_multiday_low_daily_volume_detects_one_user_and_keeps_normal_control_quiet(self):
        policy=Policy();origin=T-(8064-1)*FIVE
        refs=[];counter=1
        for index in range(8063):
            at=origin+index*FIVE;bodies=[]
            if index%288==287:
                day=index//288
                for uid in ("12","99"):
                    for n in range(2 if day>=21 else 1):
                        bodies.append(behavior(counter,uid,start=at,target=str(day)+"-"+str(n) if uid=="12" and day>=21 else "normal"));counter+=1
            refs.append(reference(bodies,start=at,policy=policy))
        bodies=[behavior(counter+i,uid,start=T,target="last-"+str(i) if uid=="12" else "normal") for i,uid in enumerate(("12","12","99","99"))]
        result,ds=self.run_case(bodies,refs=refs,at=T,policy=policy)
        signals=[d for d in self.get(ds,"long_target_enumeration") if d["details"]["horizon_windows"]==2016]
        suspect=next(d for d in signals if d["actor_key"]==bodies[0]["identity"]["actor_key"])
        control=next(d for d in signals if d["actor_key"]==bodies[-1]["identity"]["actor_key"])
        self.assertEqual((suspect["status"],suspect["observed"]),("ANOMALY",14))
        self.assertEqual((control["status"],control["observed"]),("NORMAL",1))
        self.assertEqual(suspect["details"]["reference_counts"]["periods"],3)
        # A missing source window makes the long-period claim unavailable.
        missing=deepcopy(refs);missing[-100]["status"]="MISSING"
        _,uncertain=self.run_case(bodies,refs=missing,at=T,policy=policy)
        limited=[d for d in self.get(uncertain,"long_target_enumeration") if d["actor_key"]==suspect["actor_key"] and d["details"]["horizon_windows"]==2016][0]
        self.assertEqual(limited["status"],"INSUFFICIENT_DATA")

    def test_new_contract_examples_validate_without_source_or_database(self):
        from contracts.userid.validate import ROOT
        for record in json.loads((ROOT/"repair-examples.json").read_text(encoding="utf-8")).values():validate_record(record)

    def test_r09_float_accumulation_is_identical_across_hash_seeds(self):
        program="from userid_product.analysis.statistics import js_distance; print(js_distance({str(n):n+1 for n in range(200)}, {str(n):201-n for n in range(200)}).hex())"
        outputs=[subprocess.check_output([sys.executable,'-B','-c',program],env={**os.environ,'PYTHONHASHSEED':seed},text=True) for seed in ('1','999','random')]
        self.assertEqual(len(set(outputs)),1)

    def test_r17_row_budget_stops_before_retaining_an_unbounded_collection(self):
        budget=ReadBudget(100,20,'TEST')
        budget.add({'a':'x'*40})
        with self.assertRaisesRegex(StorageError,'BYTES_BUDGET'):budget.add({'a':'x'*80})
        self.assertEqual(budget.rows,2)

    def refusal(self,n,kind,*,at=None,span_ns=None,ip="192.0.2.1"):
        when=self.at if at is None else at
        code,symbol={"ACCESS_DENIED":("G00010","UserAccessObjectsDoesNotContainAccessObject"),"INVALID_SESSION":("G00002","SessionIsNotValid"),"RATE_LIMIT":("GR0004","RequestRateLimiting")}[kind]
        bodies=[]
        for index in range(n):
            offset=1_000_000_000+index*(span_ns if span_ns is not None else (n-1)*2_000_000_000)//max(n-1,1)
            b=behavior(index+1,start=when,offset=offset,ip=ip)
            if kind=="INVALID_SESSION":self.missing_identity(b)
            b.update(api="Core.v1/LoginByOTP" if kind=="INVALID_SESSION" else "Services.v1/InvoiceRegister",service_key="Core.v1/LoginByOTP" if kind=="INVALID_SESSION" else "Services.v1/InvoiceRegister")
            b["result"].update(api_code=code,api_name=symbol,api_outcome="REPORTED_FAILURE")
            b["features"].update(actor_eligible=False,account_eligible=False,service_eligible=False,result_eligible=False)
            for direction in ("input","output"):
                b["features"][direction]["eligibility"]={k:False for k in ("targets","numeric","shape")}
            b["observations"]["attempt"]=dict(kind=kind,requested_service=None if kind=="INVALID_SESSION" else "Services.v1/WaterBills",
                result_code=code,symbol=symbol,at_ns=b["occurred_at_ns"],stage="REJECTED_BEFORE_CONFIRMED_EXECUTION")
            validate_record(b);bodies.append(b)
        return bodies

    def test_security_access_denial_positive_negative_and_exact_span_boundary(self):
        for count,span,status in ((20,38_000_000_000,"ANOMALY"),(1,0,"NORMAL"),(19,38_000_000_000,"NORMAL"),(20,30_000_000_000,"ANOMALY"),(20,29_999_999_999,"NORMAL")):
            _,ds=self.run_case(self.refusal(count,"ACCESS_DENIED",span_ns=span),refs=[])
            result=self.get(ds,"access_denied_attempts")[0]
            self.assertEqual(result["status"],status)
            self.assertEqual(result["details"]["service_role"],"REQUESTED")

    def test_security_invalid_session_positive_negative_and_exact_span_boundary(self):
        for count,span,status in ((100,50_000_000_000,"ANOMALY"),(1,0,"NORMAL"),(99,50_000_000_000,"NORMAL"),(100,30_000_000_000,"ANOMALY"),(100,29_999_999_999,"NORMAL")):
            _,ds=self.run_case(self.refusal(count,"INVALID_SESSION",span_ns=span),refs=[])
            result=self.get(ds,"invalid_session_attempts")[0]
            self.assertEqual((result["status"],result["entity_type"]),(status,"NETWORK"))
            self.assertIsNone(result["actor_key"])

    def test_security_rate_limit_positive_negative_and_discrete_count_boundary(self):
        refs=[reference(self.refusal(10,"RATE_LIMIT",at=T+index*FIVE),start=T+index*FIVE) for index in range(12)]
        for count,status in ((40,"ANOMALY"),(10,"NORMAL"),(19,"NORMAL"),(20,"ANOMALY")):
            _,ds=self.run_case(self.refusal(count,"RATE_LIMIT"),refs=refs)
            result=self.get(ds,"rate_limit_rejections")[0]
            self.assertEqual(result["status"],status)
            self.assertEqual(result["reference"]["basis"],"PAST_DATA")

    def test_r14_registry_matches_worker_and_historical_families(self):
        from userid_product.analysis.policy import METHODS
        root=Path(__file__).resolve().parents[1]
        registry=json.loads((root/'userid_product/analysis/registry.json').read_text(encoding="utf-8"))
        self.assertEqual({x['method'] for x in registry},set(METHODS))
        self.assertEqual(len(registry),30)
        matrix=list(csv.DictReader((root/"docs/userid/METHOD_ACCEPTANCE.csv").read_text(encoding="utf-8").splitlines()))
        self.assertEqual({row["method"] for row in matrix},set(METHODS))
        for row in matrix:
            if row["method"]!="payment_result":
                self.assertEqual(json.loads(row["positive_sample"])["status"],"ANOMALY")
                self.assertEqual(json.loads(row["negative_sample"])["status"],"NORMAL")
            self.assertTrue(json.loads(row["boundary_sample"])["oracle"])

        historical=list(csv.DictReader((root/'docs/userid/CRITERIA_STATUS.csv').read_text(encoding="utf-8").splitlines()))
        self.assertEqual(len(historical),30)
        for row in historical:
            for method in row['methods'].split(';'):
                entry=next(x for x in registry if x['method']==method)
                self.assertIn(row['family'],entry['historical_families'])
        for method in ('access_denied_attempts','invalid_session_attempts','rate_limit_rejections'):
            entry=next(x for x in registry if x['method']==method)
            self.assertTrue(entry['security_acceptance_required'])
            self.assertEqual(entry['production_accuracy'],'NOT_EVALUATED')


class QualificationStartup(unittest.TestCase):
    """Qualification may wait for old children, never bless a failed server."""
    def launch(self,diagnostics):
        from unittest.mock import Mock,patch
        import tempfile
        from tools.qualify_userid_storage import start_cluster
        temporary=tempfile.TemporaryDirectory();self.addCleanup(temporary.cleanup)
        root=Path(temporary.name);data=root/'data';data.mkdir()
        log=(root/'server.log').open('w',encoding='utf-8');self.addCleanup(log.close)
        alive=Mock();alive.poll.return_value=None
        attempts=[]
        def start(*args,**kwargs):
            message=diagnostics[min(len(attempts),len(diagnostics)-1)];attempts.append(message)
            if message is None:return alive
            log.write(message+'\n');log.flush();dead=Mock();dead.poll.return_value=1;return dead
        connection=Mock();connection.execute.return_value.fetchone.return_value=(str(data),)
        manager=Mock();manager.__enter__=Mock(return_value=connection);manager.__exit__=Mock(return_value=False)
        with patch('tools.qualify_userid_storage.subprocess.Popen',side_effect=start),patch('psycopg.connect',return_value=manager),patch('tools.qualify_userid_storage.time.sleep'):
            try:result=start_cluster(root,data,{'dbname':'p24_userid_test_fake'}, {},12345,log)
            except RuntimeError as error:return str(error),len(attempts)
        return result[1],len(attempts)

    def test_only_confirmed_shared_memory_shutdown_race_is_retried(self):
        error='FATAL:  pre-existing shared memory block (key 1, ID 2) is still in use'
        self.assertEqual(self.launch([error,None]),(1,2))

    def test_permanent_start_failure_is_not_reported_as_success(self):
        self.assertEqual(self.launch(['FATAL: invalid checkpoint record']),("ISOLATED_POSTGRESQL_START_FAILED",1))

    def test_shared_memory_wait_has_a_fixed_attempt_limit(self):
        error='FATAL:  pre-existing shared memory block (key 1, ID 2) is still in use'
        self.assertEqual(self.launch([error]),("ISOLATED_POSTGRESQL_START_FAILED",5))
