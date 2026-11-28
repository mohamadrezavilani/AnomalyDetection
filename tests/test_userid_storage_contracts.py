"""Portable WP02 guards and certified-boundary tests; no database needed."""
from copy import deepcopy
from dataclasses import replace
import unittest
from unittest.mock import patch

from contracts.userid.validate import ContractViolation, validate_record
from userid_product.storage import Database, StorageError
from userid_product.storage.protocol import aligned, bounded_int
from .userid_storage_fixtures import T, SEEN, batch, hit


class StorageBoundaryTests(unittest.TestCase):
    def test_database_family_rejected_before_connection(self):
        with patch("psycopg.connect") as connect:
            for name in ("postgres","p24_compact_v2","p24_design_test","p24_userid_","p24_userid_prod;drop",None):
                with self.assertRaises(StorageError):
                    Database({"dbname":name},expected_database=name,instance_id="test")
            connect.assert_not_called()

    def test_expected_database_and_instance_are_explicit(self):
        with patch("psycopg.connect") as connect:
            for config,expected,instance in (({},"p24_userid_test","x"),
                    ({"dbname":"p24_userid_a"},"p24_userid_b","x"),
                    ({"dbname":"p24_userid_a"},"p24_userid_a","../other"),
                    ({"dbname":"p24_userid_a","options":"unsafe"},"p24_userid_a","x")):
                with self.assertRaises(StorageError):
                    Database(config,expected_database=expected,instance_id=instance)
            connect.assert_not_called()

    def test_exact_time_and_integer_budget_boundaries(self):
        self.assertEqual(aligned(str(T)),T)
        for value in (T,float(T),True,"01",str(T+1)):
            with self.assertRaises(ValueError):
                aligned(value)
        for value in (True,1.0,-1):
            with self.assertRaises(ValueError):
                bounded_int(value,0,10,"TEST_LIMIT")

    def test_document_digest_ignores_processing_time_and_hit_order(self):
        rows = [hit(doc="one"),hit(doc="two",message="Input:{}")]
        a,ea = batch("p24:test",rows)
        b,eb = batch("p24:test",list(reversed(rows)),seen=str(int(SEEN)+1000))
        self.assertEqual(a["document_digest"],b["document_digest"])
        self.assertEqual(ea.source_documents,eb.source_documents)
        validate_record(a)

    def test_origin_and_metadata_mutation_change_digest(self):
        rows = [hit()]
        before,_ = batch("p24:test",rows)
        for changed in (hit(uid="13"),hit(doc="different"),hit(message="Input:{}")):
            after,_ = batch("p24:test",[changed])
            self.assertNotEqual(before["document_digest"],after["document_digest"])

    def test_old_or_unhashed_certificate_is_not_publishable(self):
        certificate,_ = batch("p24:test",[hit()])
        for field in ("contract_version","document_digest"):
            broken = deepcopy(certificate)
            if field=="contract_version":
                broken[field]="p24-userid-1.1"
            else:
                broken.pop(field)
            with self.assertRaises(ContractViolation):
                validate_record(broken)

    def test_manifest_does_not_retain_raw_source_or_user_id(self):
        _,extracted = batch("p24:test",[hit(uid="9007199254740993")])
        self.assertTrue(all(len(k)==len(v)==64 for k,v in extracted.source_documents.items()))
        self.assertNotIn("9007199254740993",str(extracted.source_documents))


if __name__=="__main__":
    unittest.main()
