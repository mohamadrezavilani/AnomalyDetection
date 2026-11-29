"""Regression scenarios from R02/R03; all values and identities are synthetic."""
from copy import deepcopy
from dataclasses import replace
import json
import unittest

from compact_behavior import extract as legacy
from contracts.userid.validate import ROOT, ContractViolation, finding_key, validate_record
from userid_product import numeric
from userid_product.analysis.engine import evaluate
from userid_product.extraction import materialize
from .test_userid_extraction import hit, extracted
from .userid_analysis_fixtures import work


def output(value):
    return materialize(extracted(hit(), hit(doc="output", message="Output:"+json.dumps(value))))


class RepairRegressions(unittest.TestCase):
    def decisions(self, body):
        observed = []
        result = evaluate(replace(work([body]),source_scope=body["source_scope"]), observe=observed.append)
        return result, observed

    def test_numeric_paths_160_and_161_do_not_abort_other_methods(self):
        for length in (160, 161):
            b = output({"x"*length: 30})
            validate_record(b)
            _, decisions = self.decisions(b)
            scalar = [d for d in decisions if d["method"] == "response_numeric"]
            self.assertEqual(len(scalar), 1)
            self.assertEqual(len(scalar[0]["dimension"]), 68)
            self.assertEqual(scalar[0]["details"]["metric_display"], '$["'+"x"*length+'"]')
            self.assertTrue(any(d["method"] == "actor_rate" for d in decisions))

    def test_versioned_contract_examples_conform_to_the_feature_boundary(self):
        base=json.loads((ROOT/"examples.json").read_text())["FeatureSet"]
        examples=json.loads((ROOT/"numeric-examples.json").read_text())
        for component in examples.values():
            value=deepcopy(base);value["output"]=component
            validate_record(value)

    def test_literal_dots_nested_keys_and_array_markers_never_coalesce(self):
        b = output({"a.b":30, "a":{"b":70}, "items[]":20, "items":[40,60]})
        data = b["features"]["output"]["data"]
        stats = data["feature_snapshot"]["numeric"]
        by_display = {v["display"]:stats[k] for k,v in data["numeric_paths_v1"]["paths"].items()}
        self.assertEqual({k:v["mean"] for k,v in by_display.items()},
                         {'$["a.b"]':30, '$["a"]["b"]':70, '$["items[]"]':20, '$["items"][*]':50})
        self.assertEqual(by_display['$["items"][*]']["count"],2)
        self.assertEqual(len(numeric.extract(3)["numeric"]),1)
        self.assertNotEqual(next(iter(numeric.extract(3)["numeric"])),
                            next(iter(numeric.extract({"":3})["numeric"])))

    def test_large_payload_retains_typed_paths_before_raw_value_is_dropped(self):
        state = extracted(hit(), hit(doc="output",message='Output:'+json.dumps(
            {"padding":"x"*20000, "a.b":30,"a":{"b":70}})))
        entry = state["facts"]["outputs"][0]
        self.assertEqual(entry["representation"],"FEATURES_ONLY_V1")
        self.assertIsNone(entry["value"])
        body = materialize(state)
        self.assertEqual(len(body["features"]["output"]["data"]["feature_snapshot"]["numeric"]),2)
        self.assertTrue(body["features"]["output"]["eligibility"]["numeric"])
        del entry["userid_numeric_v1"]
        historical = materialize(state)
        self.assertFalse(historical["features"]["output"]["eligibility"]["numeric"])
        self.assertIn("NUMERIC_PATH_ENCODING_UNAVAILABLE",historical["features"]["output"]["limitations"])
        self.assertTrue(historical["features"]["output"]["eligibility"]["shape"])

    def test_numeric_limit_is_local_and_other_methods_still_run(self):
        body = output({str(i):i for i in range(129)})
        self.assertFalse(body["features"]["output"]["eligibility"]["numeric"])
        result, decisions = self.decisions(body)
        numeric_decisions = [d for d in decisions if d["method"]=="response_numeric"]
        self.assertEqual(numeric_decisions[0]["status"],"INSUFFICIENT_DATA")
        self.assertTrue(any(d["method"]=="actor_rate" for d in decisions))
        self.assertGreater(result.summary["decision_count"],0)

    def test_catalog_id_and_display_must_match_the_typed_path(self):
        b = output({"a.b":30})
        paths = b["features"]["output"]["data"]["numeric_paths_v1"]["paths"]
        next(iter(paths.values()))["display"] = '$["a"]["b"]'
        with self.assertRaisesRegex(ContractViolation,"numeric_path_display_mismatch"):
            validate_record(b)

    def test_numeric_aggregate_overflow_cannot_abort_other_methods(self):
        from .userid_analysis_fixtures import behavior
        observed=[]
        result=evaluate(work([behavior(1,numeric=1e308),behavior(2,numeric=1e308)]),observe=observed.append)
        self.assertGreater(result.summary["decision_count"],0)
        self.assertEqual([d["status"] for d in observed if d["method"]=="response_numeric"],["INSUFFICIENT_DATA"])

    def test_numeric_adapter_leaves_the_frozen_parser_dependency_unchanged(self):
        dependency = legacy.facts.__globals__["packed"]
        output({"a.b":30})
        self.assertIs(legacy.facts.__globals__["packed"],dependency)
        self.assertNotIn("userid_numeric_v1",dependency({"a.b":30}))

    def test_result_rejects_invalid_key_unaligned_time_and_impossible_coverage(self):
        base = json.loads((ROOT/"examples.json").read_text())["AnalysisResult"]
        for field in ("key","time","coverage"):
            value = deepcopy(base)
            if field=="key":value["finding_key"]="0"*64
            elif field=="time":
                value["window_start_ns"]=str(int(value["window_start_ns"])+1)
                value["finding_key"]=finding_key(value)
            else:value["details"]["coverage_eligible"]=value["details"]["coverage_total"]+1
            with self.assertRaises(ContractViolation):validate_record(value)
