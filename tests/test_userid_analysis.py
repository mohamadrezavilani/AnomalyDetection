"""Independent positive/negative, causal and failure-boundary WP03 oracles."""
from copy import deepcopy
from dataclasses import replace
import json
from pathlib import Path
import unittest

from compact_behavior.extract import digest
from contracts.userid.validate import SCHEMA,validate_record,ContractViolation
from userid_product.analysis import Policy
from userid_product.analysis.engine import evaluate
from userid_product.analysis.policy import METHODS
from userid_product.analysis.statistics import burst,robust,js_distance
from userid_product.analysis.summary import build,entity_id
from userid_product.extraction import materialize,fragment,merge,behavior_hash,state_hash
from userid_product.source import normalize
from userid_product.storage.protocol import FIVE
from .userid_analysis_fixtures import T,SCOPE,behavior,work,reference,history
from .test_userid_extraction import hit,record,extracted


class DetectorOracles(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.refs=history()
        cls.target=T+12*FIVE

    def test_source_lock_timeout_is_a_waiting_receipt(self):
        from unittest.mock import Mock
        from psycopg.errors import LockNotAvailable
        from userid_product.analysis.runner import run_one
        repository=Mock();repository.select_work.side_effect=LockNotAvailable('synthetic contention')
        self.assertEqual(run_one(repository,SCOPE),{'status':'WAITING_FOR_SOURCE_LOCK'})
        repository.commit_analysis.assert_not_called()

    def test_other_database_failures_are_not_hidden_as_lock_waiting(self):
        from unittest.mock import Mock
        from psycopg.errors import QueryCanceled
        from userid_product.analysis.runner import run_one
        repository=Mock();repository.select_work.side_effect=QueryCanceled('synthetic statement timeout')
        with self.assertRaises(QueryCanceled):run_one(repository,SCOPE)

    def run_case(self,bodies,refs=None,*,start=None,policy=Policy()):
        decisions=[]
        batch=evaluate(work(bodies,start=self.target if start is None else start,refs=self.refs if refs is None else refs,policy=policy),policy,observe=decisions.append)
        return batch,decisions

    def select(self,decisions,method,*,kind=None):
        return [d for d in decisions if d["method"]==method and (kind is None or d["entity_type"]==kind)]

    def test_registry_matches_closed_contract_and_all_methods_have_health(self):
        schema=set(SCHEMA["$defs"]["AnalysisResult"]["properties"]["method"]["enum"])
        self.assertEqual(set(METHODS),schema);self.assertEqual(len(schema),30)
        batch,_=self.run_case([behavior(start=self.target)],refs=[])
        self.assertEqual(set(batch.health),schema)
        self.assertFalse(batch.findings)

    def test_all_synthetic_behaviors_obey_production_boundary(self):
        for b in [behavior(),behavior(uid="9223372036854775807",numeric=-2.5)]:validate_record(b)

    def test_actor_and_service_rate_normal_then_burst(self):
        for count,status in ((12,"NORMAL"),(90,"ANOMALY")):
            _,ds=self.run_case([behavior(1+a*1000+n,str(12+a),start=self.target,offset=(n+1)*1_000_000_000) for a in range(3) for n in range(count)],refs=history(actors=4))
            for method in ("actor_rate","service_rate","peer_actor_rate"):
                self.assertEqual(self.select(ds,method)[0]["status"],status)

    def test_personal_heavy_user_is_not_judged_against_light_peer_mean(self):
        refs=history(actors=1,requests=80)
        _,ds=self.run_case([behavior(n+1,start=self.target,offset=(n+1)*1_000_000_000) for n in range(80)],refs)
        result=self.select(ds,"actor_rate")[0]
        self.assertEqual(result["status"],"NORMAL");self.assertEqual(result["details"]["reference_mode"],"PERSONAL")

    def test_statistical_cold_start_has_no_enumeration_engineering_floor(self):
        _,ds=self.run_case([behavior(n+1,start=self.target,target=str(n)) for n in range(100)],refs=[])
        for method in ("target_diversity","actor_rate","repeated_target"):
            self.assertEqual(self.select(ds,method)[0]["status"],"INSUFFICIENT_DATA")

    def test_target_diversity_and_repeat_are_distinct_axes(self):
        _,ds=self.run_case([behavior(n+1,start=self.target,target=str(n)) for n in range(30)])
        self.assertEqual(self.select(ds,"target_diversity")[0]["status"],"ANOMALY")
        self.assertEqual(self.select(ds,"repeated_target")[0]["status"],"NORMAL")
        _,ds=self.run_case([behavior(n+1,start=self.target) for n in range(80)])
        self.assertEqual(self.select(ds,"repeated_target")[0]["status"],"ANOMALY")

    def test_payload_userid_and_output_billid_are_never_subjects(self):
        bodies=[behavior(n+1,start=self.target) for n in range(20)]
        for b in bodies:
            b["features"]["input"]["data"]["inquiry_subjects_v1"]={}
            b["features"]["output"]["data"]["inquiry_subjects_v1"]={"WaterBillID":digest(str(b["request_id"]))}
        _,ds=self.run_case(bodies)
        self.assertEqual(self.select(ds,"target_diversity")[0]["status"],"INSUFFICIENT_DATA")

    def test_late_content_cannot_leak_into_earlier_decision(self):
        bodies=[behavior(n+1,start=self.target,target=str(n)) for n in range(30)]
        for b in bodies:b["features"]["input"]["observed_at_ns"]=str(self.target+FIVE)
        _,ds=self.run_case(bodies)
        self.assertEqual(self.select(ds,"target_diversity")[0]["reason_code"],"CURRENT_FEATURE_COVERAGE_UNAVAILABLE")

    def test_measurement_reports_actual_eligible_samples_not_all_requests(self):
        bodies=[behavior(n+1,start=self.target) for n in range(20)]
        for b in bodies[:2]:b["features"]["output"]["eligibility"]["numeric"]=False
        _,ds=self.run_case(bodies)
        d=self.select(ds,"response_numeric")[0]
        self.assertEqual(d["details"]["coverage_total"],20)
        self.assertEqual(d["details"]["coverage_eligible"],18)
        for b in bodies[:4]:b["features"]["output"]["eligibility"]["numeric"]=False
        _,ds=self.run_case(bodies);d=self.select(ds,"response_numeric")[0]
        self.assertEqual(d["status"],"INSUFFICIENT_DATA");self.assertEqual(d["details"]["coverage_eligible"],16)

    def test_negative_numeric_reference_is_not_clamped_to_zero(self):
        refs=history(numeric=-100.)
        _,ds=self.run_case([behavior(n+1,start=self.target,numeric=-100.) for n in range(20)],refs)
        self.assertEqual(self.select(ds,"response_numeric")[0]["status"],"NORMAL")
        _,ds=self.run_case([behavior(n+1,start=self.target,numeric=-1000.) for n in range(20)],refs)
        self.assertEqual(self.select(ds,"response_numeric")[0]["status"],"ANOMALY")

    def test_partial_target_set_is_never_normal(self):
        policy=replace(Policy(),distinct_values=2)
        refs=history(policy=policy)
        _,ds=self.run_case([behavior(n+1,start=self.target,target=str(n)) for n in range(20)],refs,policy=policy)
        self.assertEqual(self.select(ds,"target_diversity")[0]["status"],"INSUFFICIENT_DATA")

    def test_schema_numeric_latency_and_span_shift_separately(self):
        for kind in ("shape","numeric","duration","span"):
            bodies=[behavior(n+1,start=self.target,**{"shape":"new"} if kind=="shape" else {"numeric":1000} if kind=="numeric" else {"duration":1000} if kind=="duration" else {}) for n in range(20)]
            if kind=="span":
                for b in bodies:b["observations"]["timing"]["first_evidence_ns"]=str(int(b["occurred_at_ns"])-900_000_000)
            _,ds=self.run_case(bodies)
            method={"shape":"response_shape","numeric":"response_numeric","duration":"service_latency","span":"request_span"}[kind]
            self.assertEqual(self.select(ds,method)[0]["status"],"ANOMALY",kind)
            if kind=="span":self.assertEqual(self.select(ds,"service_latency")[0]["status"],"NORMAL")

    def test_reported_result_shift_is_not_financial_truth(self):
        _,ds=self.run_case([behavior(n+1,start=self.target,code="G01234") for n in range(20)])
        self.assertEqual(self.select(ds,"reported_result")[0]["status"],"ANOMALY")
        self.assertEqual(self.select(ds,"payment_result")[0]["status"],"OUT_OF_SCOPE")

    def test_service_workflow_change_uses_trace_presence_not_payload(self):
        bodies=[behavior(n+1,start=self.target) for n in range(20)]
        for b in bodies:b["observations"]["trace"]["entries"][0]["path"]="Synthetic.Provider.NewRoute"
        _,ds=self.run_case(bodies)
        for method in ("workflow_change","service_workflow"):
            self.assertEqual(self.select(ds,method)[0]["status"],"ANOMALY")

    def test_trace_limit_marks_workflow_unavailable(self):
        bodies=[behavior(n+1,start=self.target) for n in range(20)]
        for b in bodies:b["observations"]["trace"]["limited"]=True
        _,ds=self.run_case(bodies)
        self.assertEqual(self.select(ds,"service_workflow")[0]["status"],"INSUFFICIENT_DATA")

    def test_trusted_context_rotation_is_not_identity_linkage(self):
        bodies=[behavior(n+1,start=self.target,ip=f"192.0.2.{n+1}") for n in range(20)]
        _,ds=self.run_case(bodies)
        self.assertEqual(self.select(ds,"ip_rotation")[0]["status"],"ANOMALY")
        for b in bodies:b["observations"]["request_context"]["values"]["ip"][0]["sources"]=["body.IP"]
        _,ds=self.run_case(bodies)
        self.assertEqual(self.select(ds,"ip_rotation")[0]["status"],"INSUFFICIENT_DATA")

    def test_ip_observed_after_completion_or_truncated_is_not_a_cohort(self):
        from userid_product.analysis.summary import ip
        b=behavior(start=self.target)
        b["observations"]["request_context"]["values"]["ip"][0]["first_ns"]=str(int(b["occurred_at_ns"])+1)
        self.assertIsNone(ip(b,self.target+FIVE))
        b=behavior(start=self.target);b["observations"]["request_context"]["limited"]=["ip_values"]
        self.assertIsNone(ip(b,self.target+FIVE))

    def test_missing_identity_preserves_service_but_does_not_create_actor(self):
        b=behavior(start=self.target);i=b["identity"]
        i.update(status="MISSING",user_id=None,actor_key=None,candidate_user_ids=[],identity_as_of_ns=None,evidence=[])
        b["features"]["actor_eligible"]=False
        batch,_=self.run_case([b],refs=[])
        self.assertEqual(batch.summary["counts"]["SERVICE_REQUESTS"],1)
        self.assertEqual(batch.summary["actor_population"],0)
        self.assertFalse(any(k.startswith("ACTOR:") for k in batch.entities))

    def test_duplicate_request_is_rejected_not_double_counted(self):
        b=behavior(start=self.target)
        with self.assertRaisesRegex(ValueError,"DUPLICATE"):self.run_case([b,b])

    def test_future_reference_is_rejected(self):
        with self.assertRaisesRegex(ValueError,"FUTURE_REFERENCE"):
            self.run_case([behavior(start=self.target)],[reference([behavior(start=self.target)],start=self.target)])

    def test_dirty_incompatible_and_missing_refs_do_not_become_zeros(self):
        refs=deepcopy(self.refs)
        for row,status in zip(refs,("DIRTY","INCOMPATIBLE","MISSING")):row["status"]=status
        _,ds=self.run_case([behavior(start=self.target)],refs)
        self.assertEqual(self.select(ds,"actor_rate")[0]["status"],"INSUFFICIENT_DATA")

    def test_policy_change_requires_new_snapshot_and_baseline_version(self):
        policy=replace(Policy(),mad_multiplier=7.)
        self.assertNotEqual(policy.model_version,Policy().model_version)
        with self.assertRaisesRegex(ValueError,"POLICY_SNAPSHOT"):evaluate(work([behavior()]),policy)

    def test_equal_timestamps_do_not_manufacture_service_order(self):
        _,ds=self.run_case([behavior(n+1,start=self.target) for n in range(25)])
        self.assertEqual(self.select(ds,"service_sequence")[0]["reason_code"],"ORDER_AMBIGUOUS_OR_TRUNCATED")
        self.assertEqual(self.select(ds,"timing_regularization")[0]["status"],"INSUFFICIENT_DATA")

    def test_closed_window_required_even_during_warmup(self):
        with self.assertRaisesRegex(ValueError,"NOT_CLOSED"):evaluate(work([behavior()]),analyzed_at_ns=str(T))

    def test_anomaly_keys_and_receipts_are_deterministic(self):
        bodies=[behavior(n+1,start=self.target,target=str(n)) for n in range(30)]
        first,_=self.run_case(bodies);second,_=self.run_case(list(reversed(bodies)))
        self.assertEqual(first.summary,second.summary)
        self.assertEqual([f["finding_key"] for f in first.findings],[f["finding_key"] for f in second.findings])

    def test_normal_decisions_have_an_auditable_receipt(self):
        batch,decisions=self.run_case([behavior(n+1,start=self.target) for n in range(12)])
        self.assertEqual(batch.summary["decision_count"],len(decisions))
        self.assertEqual(batch.findings,[d for d in decisions if d["status"]=="ANOMALY"])
        self.assertEqual(len(batch.summary["decision_digest"]),64)

    def test_empty_source_has_visible_health_and_service_drop(self):
        batch,ds=self.run_case([])
        self.assertEqual(self.select(ds,"service_rate")[0]["status"],"ANOMALY")
        self.assertTrue(self.select(ds,"service_rate")[0]["details"]["lower_is_anomalous"])
        self.assertFalse(self.select(ds,"service_rate")[0]["witnesses"])
        self.assertIn("coverage_evidence",self.select(ds,"service_rate")[0]["details"])

    def test_service_traversal_and_service_mix_change(self):
        bodies=[behavior(n+1,start=self.target,service="Services.v1/GasBills" if n%2 else "Services.v1/WaterBills") for n in range(30)]
        _,ds=self.run_case(bodies)
        self.assertEqual(self.select(ds,"service_mix")[0]["status"],"ANOMALY")
        # More different services than past same-actor count; no session metric.
        bodies=[behavior(n+1,start=self.target,service="Services.synthetic/Service"+str(n)) for n in range(20)]
        _,ds=self.run_case(bodies)
        self.assertEqual(self.select(ds,"service_traversal")[0]["status"],"ANOMALY")

    def test_userid_population_and_shared_target_count_distinct_users(self):
        bodies=[behavior(1+a*100+n,str(100+a),start=self.target) for a in range(20) for n in range(12)]
        _,ds=self.run_case(bodies)
        for method in ("actor_population","shared_targets","service_population"):
            self.assertEqual(self.select(ds,method)[0]["status"],"ANOMALY",method)
        row=build(work(bodies,start=self.target),Policy()).entities["SERVICE:Services.v1/WaterBills"]
        self.assertEqual(len(row["actors"]),20)
        self.assertEqual(max(map(len,row["shared_targets"]["Services.v1/WaterBills::WaterBillID"].values())),20)

    def test_business_observation_changes_without_changing_outer_api_code(self):
        def provider(b,code):
            b["observations"]["business"].update(status="OBSERVED",provider="Synthetic.ReviewedProvider",code=code,reported_class="reported",observed_at_ns=b["occurred_at_ns"])
            return b
        refs=[]
        for w in range(12):
            at=T+w*FIVE
            refs.append(reference([provider(behavior(1+w*100+n,start=at),"OLD") for n in range(20)],start=at))
        _,ds=self.run_case([provider(behavior(n+1,start=self.target),"NEW") for n in range(20)],refs)
        self.assertEqual(self.select(ds,"business_result")[0]["status"],"ANOMALY")
        self.assertEqual(self.select(ds,"reported_result")[0]["status"],"NORMAL")
        _,ds=self.run_case([provider(behavior(n+1,start=self.target),"OLD") for n in range(20)],refs)
        self.assertEqual(self.select(ds,"business_result")[0]["status"],"NORMAL")

    def test_reported_otp_result_is_an_explicit_proxy(self):
        route="Core.v1/LoginByOTP"
        refs=history(service=route)
        _,ds=self.run_case([behavior(n+1,start=self.target,service=route,code="G00003") for n in range(20)],refs)
        self.assertEqual(self.select(ds,"otp_result")[0]["status"],"ANOMALY")
        _,ds=self.run_case([behavior(n+1,start=self.target,service=route) for n in range(20)],refs)
        self.assertEqual(self.select(ds,"otp_result")[0]["status"],"NORMAL")
        _,ds=self.run_case([behavior(n+1,start=self.target,service="Core.v1/LoginByGoogle") for n in range(20)],history(service="Core.v1/LoginByGoogle"))
        self.assertEqual(self.select(ds,"otp_result")[0]["status"],"OUT_OF_SCOPE")

    def test_hourly_rate_uses_whole_complete_disjoint_periods(self):
        policy=replace(Policy(),reference_windows=288)
        refs=history(windows=156,actors=1,requests=4,policy=policy)
        at=T+156*FIVE
        _,ds=self.run_case([behavior(n+1,start=at,offset=(n+1)*1_000_000_000) for n in range(100)],refs,start=at,policy=policy)
        hourly=[d for d in self.select(ds,"multi_scale_rate") if d["details"]["horizon_windows"]==12][0]
        self.assertEqual(hourly["observed"],144)
        self.assertEqual(hourly["status"],"ANOMALY")
        refs=refs[:-1]
        _,ds=self.run_case([behavior(start=at)],refs,start=at,policy=policy)
        hourly=[d for d in self.select(ds,"multi_scale_rate") if d["details"]["horizon_windows"]==12][0]
        self.assertEqual(hourly["reason_code"],"HORIZON_GAP_OR_FEATURE_LIMIT")

    def test_long_distinct_targets_and_ips_are_exact_unions(self):
        policy=replace(Policy(),horizons=(2,),reference_windows=50)
        refs=history(windows=26,actors=1,requests=4,policy=policy)
        at=T+26*FIVE
        bodies=[behavior(n+1,start=at,target=str(n),ip=f"192.0.2.{n+1}") for n in range(30)]
        _,ds=self.run_case(bodies,refs,start=at,policy=policy)
        target=self.select(ds,"long_target_enumeration")[0]
        network=self.select(ds,"long_ip_rotation")[0]
        self.assertEqual(target["observed"],31);self.assertEqual(network["observed"],30)
        for d in (target,network):self.assertEqual(d["status"],"ANOMALY")
        _,ds=self.run_case([behavior(start=at)],refs,start=at,policy=policy)
        self.assertEqual(self.select(ds,"long_target_enumeration")[0]["observed"],1)

    def test_long_week_remains_warmup_without_a_week_of_data(self):
        _,ds=self.run_case([behavior(start=self.target)])
        week=[d for d in self.select(ds,"long_target_enumeration") if d["details"]["horizon_windows"]==2016][0]
        self.assertEqual(week["status"],"INSUFFICIENT_DATA")

    def test_fast_regular_timing_against_irregular_history(self):
        refs=[]
        for w in range(12):
            at=T+w*FIVE;bodies=[]
            for actor in range(4):
                elapsed=1
                for n in range(26):
                    elapsed+=5 if n%2 else 11
                    bodies.append(behavior(1+w*10000+actor*100+n,str(12+actor),start=at,offset=elapsed*1_000_000_000))
            refs.append(reference(bodies,start=at))
        _,ds=self.run_case([behavior(n+1,start=self.target,offset=(n+1)*3_000_000_000) for n in range(26)],refs)
        self.assertEqual(self.select(ds,"timing_regularization")[0]["status"],"ANOMALY")
        elapsed=1;normal=[]
        for n in range(26):
            elapsed+=5 if n%2 else 11
            normal.append(behavior(n+1,start=self.target,offset=elapsed*1_000_000_000))
        _,ds=self.run_case(normal,refs)
        self.assertEqual(self.select(ds,"timing_regularization")[0]["status"],"NORMAL")

    def test_sequence_fit_and_calibration_are_causal_and_cover_new_user(self):
        refs=history(windows=36,actors=3,requests=22)
        at=T+36*FIVE
        bodies=[behavior(n+1,"999",start=at,offset=(n+1)*2_000_000_000,service="Services.v1/GasBills" if n%2 else "Services.v1/WaterBills") for n in range(22)]
        _,ds=self.run_case(bodies,refs,start=at)
        self.assertEqual(self.select(ds,"service_sequence")[0]["status"],"ANOMALY")
        _,ds=self.run_case([behavior(n+1,"999",start=at,offset=(n+1)*2_000_000_000) for n in range(22)],refs,start=at)
        self.assertEqual(self.select(ds,"service_sequence")[0]["status"],"NORMAL")

    def test_isolation_forest_chronological_calibration_and_degenerate_warmup(self):
        refs=[]
        for w in range(12):
            at=T+w*FIVE
            bodies=[behavior(1+w*100000+a*1000+n,str(100+a),start=at,offset=(n+1)*1_000_000_000,service="Services.synthetic/S"+str(n%((1+a%4) if w<8 else 2))) for a in range(20) for n in range((5+a) if w<8 else 15)]
            refs.append(reference(bodies,start=at))
        _,ds=self.run_case([behavior(n+1,"999",start=self.target,offset=(n+1)*500_000_000,service="Services.synthetic/Novel"+str(n%100)) for n in range(500)],refs)
        forest=self.select(ds,"isolation_forest")[0]
        self.assertEqual(forest["status"],"ANOMALY")
        self.assertEqual(forest["details"]["score_kind"],"ISOLATION_PATH_SCORE_NOT_PROBABILITY")
        _,ds=self.run_case([behavior(n+1,"999",start=self.target,service="Services.synthetic/S"+str(n%2)) for n in range(15)],refs)
        self.assertEqual(self.select(ds,"isolation_forest")[0]["status"],"NORMAL")
        _,ds=self.run_case([behavior(n+1,start=self.target) for n in range(20)],history(actors=20,requests=12))
        self.assertEqual(self.select(ds,"isolation_forest")[0]["status"],"INSUFFICIENT_DATA")

    def test_empty_windows_do_not_manufacture_isolation_forest_readiness(self):
        refs=history(actors=0)
        refs[0]["summary"]["actor_vectors"]=[[float(n%5),float(n%3),.5,1.] for n in range(128)]
        refs[-1]["summary"]["actor_vectors"]=[[1.,1.,.5,1.] for _ in range(40)]
        _,ds=self.run_case([behavior(n+1,start=self.target) for n in range(20)],refs)
        self.assertEqual(self.select(ds,"isolation_forest")[0]["status"],"INSUFFICIENT_DATA")


class ObservationAndMathOracles(unittest.TestCase):
    def test_1day_and_7day_reducers_union_exact_sets_and_reject_a_gap(self):
        from userid_product.analysis.periods import collect
        from userid_product.analysis.summary import _row
        for horizon in (288,2016):
            row=_row("ACTOR","a"*64);row.update(count=1,ip_covered=1,ips=["same-ip"])
            row["targets"]={"axis":dict(total=1,covered=1,counts={"same-target":1},limited=False)}
            lookup=lambda at:(True,row)
            self.assertEqual(collect(T+horizon*FIVE,horizon,lookup,"long_ip_rotation",None,Policy()),(1,horizon))
            self.assertEqual(collect(T+horizon*FIVE,horizon,lookup,"long_target_enumeration","axis",Policy()),(1,horizon))
            lookup=lambda at:(False,None) if at==T+17*FIVE else (True,row)
            self.assertIsNone(collect(T+horizon*FIVE,horizon,lookup,"long_ip_rotation",None,Policy()))

    def test_seasonal_reference_requires_four_distinct_matching_weekdays(self):
        from userid_product.analysis.seasonality import select,calendar
        week=2016*FIVE
        refs=[dict(start_ns=str(T+w*week+i*FIVE)) for w in range(4) for i in range(3)]
        selected,reason=select(refs,str(T+4*week),Policy())
        self.assertEqual(reason,"REFERENCE_SAME_HOUR_WEEKDAY");self.assertEqual(len(selected),12)
        self.assertEqual(calendar(T).hour,13)
        self.assertEqual(select(refs[:9],str(T+4*week),Policy())[1],"SEASONAL_REFERENCE_UNAVAILABLE")

    def test_duplicate_semantic_log_with_new_origin_does_not_inflate_trace_or_revision_signature(self):
        left=fragment(record(hit(doc="original")));copy=fragment(record(hit(doc="copy")))
        self.assertEqual(behavior_hash(materialize(left)),behavior_hash(materialize(merge(left,copy))))

    def test_provider_reported_empty_never_asserts_no_bill_or_payment_settlement(self):
        root=hit(path="Services.v1/ElectricBills")
        provider="ClientAyanCoInquiry.ElectricityBillInquiry"
        b=materialize(extracted(root,hit(doc="provider-in",path=provider,message='Input:{"ElectricityBillID":"synthetic"}'),
                hit(doc="provider-out",path=provider,message='Output:{"Status":{"Code":"GD2018"},"Parameters":null}')))
        self.assertEqual(b["observations"]["business"]["status"],"OBSERVED")
        self.assertEqual(b["observations"]["business"]["reported_class"],"empty")
        self.assertEqual(b["result"]["business_state"],"UNKNOWN");self.assertEqual(b["result"]["financial_state"],"OUT_OF_SCOPE")

    def test_trace_merge_permutations_and_replay_are_idempotent(self):
        a=fragment(record(hit(doc="a",path="Services.v1/WaterBills")))
        b=fragment(record(hit(doc="b",path="ClientSynthetic.Route",message="Input:{}")))
        left=merge(a,b);right=merge(b,a)
        self.assertEqual(state_hash(left),state_hash(right));self.assertEqual(state_hash(left),state_hash(merge(left,b)))
        self.assertEqual(len(materialize(left)["observations"]["trace"]["entries"]),2)

    def test_http_duration_and_trace_span_are_different_units(self):
        b=materialize(extracted(hit()))
        self.assertEqual(b["observations"]["timing"]["reported_duration_ms"],12.5)
        self.assertEqual(b["observations"]["timing"]["first_evidence_ns"],b["observations"]["timing"]["last_evidence_ns"])

    def test_trace_overflow_is_bounded_and_monotone(self):
        state=None
        for n in range(70):state=merge(state,fragment(record(hit(doc=str(n),path="Synthetic.Path"+str(n),message="Input:{}"))))
        trace=materialize(state)["observations"]["trace"]
        self.assertTrue(trace["limited"]);self.assertEqual(len(trace["entries"]),64)
        self.assertTrue(materialize(merge(state,fragment(record(hit()))))["observations"]["trace"]["limited"])

    def test_burst_interval_is_half_open(self):
        self.assertEqual(burst([0,29_999_999_999]),2)
        self.assertEqual(burst([0,30_000_000_000]),1)

    def test_zero_mad_has_positive_spread(self):
        threshold,center,mad=robust([12]*12,count=True)
        self.assertEqual((center,mad),(12,0));self.assertGreater(threshold,12)

    def test_distribution_distance_has_expected_limits(self):
        self.assertEqual(js_distance({"a":5},{"a":20}),0)
        self.assertEqual(js_distance({"a":5},{"b":20}),1)

    def test_unapproved_cold_floor_fails_contract(self):
        records=[];evaluate(work([behavior()]),observe=records.append)
        value=records[0];value.update(status="NORMAL",observed=1,threshold=10)
        value["reference"]["basis"]="ENGINEERING_FLOOR"
        with self.assertRaises(ContractViolation):validate_record(value)
