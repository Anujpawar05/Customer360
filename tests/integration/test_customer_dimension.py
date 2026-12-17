"""Point-in-time customer profiles using the actual rendered identity and dimension SQL."""
import unittest
from pathlib import Path

from jinja2 import Environment, StrictUndefined

import test_identity_bridge as bridge_fixture
from test_identity_bridge import digest


DBT = Path(__file__).resolve().parents[2] / "dbt_project"


class TestCustomerDimension(unittest.TestCase):
    def setUp(self):
        self.fixture = bridge_fixture.TestIdentityBridge()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.db = self.fixture.db
        self.db.create_function("regexp_replace", 3, lambda value, pattern, replacement: value.strip())
        self.db.execute("""
            create table int_crm_versions (
                crm_customer_id, customer_name, city, loyalty_tier, updated_at,
                ingested_at, is_synthetic
            )
        """)

    def crm(self, identity="C", day=1, name="Example", city="Pune", tier="basic",
            loyalty="L", web=None, arrived=None):
        self.fixture.crm(identity, day, loyalty, web, arrived=arrived)
        self.db.execute("insert into int_crm_versions values (?,?,?,?,?,?,?)",
                        (identity, name, city, tier, day, arrived or day, True))

    def sql(self, path):
        return Environment(undefined=StrictUndefined).from_string(
            (DBT / f"{path}.sql").read_text(encoding="utf-8-sig")
        ).render(
            config=lambda **kw: "", ref=lambda name: name,
            identity_knowledge_cutoff=lambda: str(self.cutoff),
            var=lambda *args: self.cutoff,
        )

    def errors(self, name):
        return self.db.execute(self.sql("tests/assert_customer_" + name)).fetchall()

    def build(self, cutoff=10, historical=False):
        self.cutoff = cutoff
        if not historical:
            self.fixture.build(cutoff)
        for folder, model in (("integration", "int_customer_profile_periods"),
                              ("core", "dim_customer")):
            self.db.execute(f"drop table if exists {model}")
            self.db.execute(f"create table {model} as " + self.sql(f"models/{folder}/{model}"))
        for check in ("dimension_intervals", "dimension_coverage", "profile_provenance",
                      "profile_reconciliation"):
            self.assertFalse(self.errors(check), check)
        rows = self.db.execute("select * from dim_customer").fetchall()
        self.assertEqual(len(rows), len({r["customer_sk"] for r in rows}))
        self.assertEqual(sum(r["is_unknown"] for r in rows), 1)
        self.assertNotIn("email", rows[0].keys())
        self.assertNotIn("loyalty_id", rows[0].keys())
        return [dict(r) for r in rows if not r["is_unknown"]]

    def at(self, anchor, day):
        key = digest("customer:v1:" + anchor)
        rows = self.db.execute("""
            select * from dim_customer
            where customer_id = ? and valid_from <= ?
                and (valid_to is null or ? < valid_to)
        """, (key, day, day)).fetchall()
        self.assertLessEqual(len(rows), 1)
        return dict(rows[0]) if rows else None

    def test_empty_unknown(self):
        self.assertEqual(self.build(), [])
        row = self.db.execute("select * from dim_customer").fetchone()
        self.assertEqual(row["customer_sk"], digest("unknown:customer"))
        self.assertIsNone(row["valid_from"])

    def test_crm_versions_and_exact_boundary(self):
        self.crm()
        self.crm(day=4, city="Nagpur", tier="gold")
        self.crm(day=6, city="Nagpur", tier="gold")
        self.assertEqual(len(self.build()), 2)
        first = self.at("crm:C", 3)
        second = self.at("crm:C", 4)
        self.assertEqual((first["city"],first["valid_to"]), ("Pune",4))
        self.assertEqual((second["city"],second["loyalty_tier"]), ("Nagpur","gold"))
        self.assertTrue(second["is_current"])
        self.assertNotEqual(first["customer_sk"], second["customer_sk"])

    def test_canonical_crm_id(self):
        self.crm()
        self.db.execute("update int_crm_versions set crm_customer_id = ' C '")
        self.build()
        self.assertEqual(self.at("crm:C", 1)["crm_customer_id"], "C")
        self.assertEqual(self.at("crm:C", 1)["city"], "Pune")

    def test_null_attribute_change(self):
        self.crm()
        self.crm(day=4, city=None)
        self.crm(day=7, city="Pune")
        self.assertEqual(len(self.build()), 3)
        self.assertIsNone(self.at("crm:C", 4)["city"])
        self.assertEqual(self.at("crm:C", 7)["city"], "Pune")

    def test_replay_and_metadata_only_update(self):
        self.crm()
        self.fixture.add("pos", "P", 2, "L")
        a = self.build(4)
        self.assertEqual(a, self.build(4))
        self.crm(day=5)
        self.fixture.add("pos", "P", 6, "L")
        b = self.build(7)
        for row in a + b:
            row.pop("knowledge_cutoff")
        self.assertEqual(a, b)

    def test_distinct_unmatched_customers_without_fabricated_profiles(self):
        for channel in ("pos","mobile","web"):
            self.fixture.add(channel, "7", 2, "7" if channel == "web" else None)
        rows = self.build()
        self.assertEqual(len(rows), 3)
        self.assertEqual(len({r["customer_id"] for r in rows}), 3)
        self.assertTrue(all(r["crm_customer_id"] is None and r["customer_name"] is None for r in rows))
        self.assertFalse(self.at("web:7", 2)["anchor_is_synthetic"])

    def test_crm_attributes_follow_observed_web_anchor(self):
        self.crm(web="42")
        self.fixture.add("pos", "P", 2, "L")
        self.fixture.add("web", "42", 4, "42")
        self.assertEqual(len(self.build()), 2)
        self.assertEqual(self.at("crm:C", 3)["valid_to"], 4)
        self.assertIsNone(self.at("crm:C", 4))
        web = self.at("web:42", 4)
        self.assertEqual(web["crm_customer_id"], "C")
        self.assertTrue(web["is_synthetic_profile"])
        self.assertFalse(web["anchor_is_synthetic"])

    def test_retired_web_anchor_and_returning_crm_gap(self):
        self.crm(web="42")
        self.fixture.add("web", "42", 3, "42")
        self.crm(day=6, web=None)
        self.build()
        self.assertIsNone(self.at("crm:C", 4))
        self.assertEqual(self.at("crm:C", 6)["valid_from"], 6)
        self.assertIsNone(self.at("web:42", 6)["crm_customer_id"])
        self.assertEqual(self.at("web:42", 5)["crm_customer_id"], "C")

    def test_conflicted_inactive_claimant_separate_profile(self):
        self.crm()
        self.fixture.add("pos", "P", 2, "L")
        self.fixture.add("pos", "Q", 4, "L")
        self.build()
        self.assertIsNone(self.at("pos:P", 3))
        self.assertIsNone(self.at("pos:P", 4)["crm_customer_id"])
        self.assertNotEqual(self.at("pos:P", 4)["customer_id"], self.at("pos:Q", 4)["customer_id"])

    def test_late_attribute_rebuild_and_historical_cutoff(self):
        self.crm()
        self.crm(day=7, city="Mumbai")
        before = self.build(8)
        self.crm(day=4, city="Nagpur", arrived=9)
        self.assertEqual(len(self.build(9)), 3)
        self.assertEqual(self.at("crm:C", 4)["city"], "Nagpur")
        self.assertEqual(self.build(8, historical=True), before)

    def test_future_effective_and_future_ingested_excluded(self):
        self.crm()
        self.crm(day=3, city="Late", arrived=8)
        self.crm(day=7, city="Future", arrived=5)
        self.assertEqual(len(self.build(6)), 1)
        self.assertEqual(self.at("crm:C", 5)["city"], "Pune")

    def test_same_attribute_on_distinct_crm_owners_not_merged(self):
        self.crm("C", loyalty="L")
        self.crm("B", loyalty="M")
        rows = self.build()
        self.assertEqual(len(rows), 2)
        self.assertNotEqual(rows[0]["customer_id"], rows[1]["customer_id"])

    def test_reconciliation_detects_gap_and_missing_unknown(self):
        self.crm()
        self.crm(day=4, city="Nagpur")
        self.build()
        self.db.execute("delete from dim_customer where valid_from = 1")
        self.assertTrue(self.errors("dimension_coverage"))
        self.assertTrue(self.errors("profile_reconciliation"))
        self.db.execute("delete from dim_customer where is_unknown")
        self.assertTrue(self.errors("dimension_intervals"))

    def test_provenance_detects_fabricated_attribute(self):
        self.crm()
        self.build()
        self.db.execute("update int_customer_profile_periods set city = 'Fabricated'")
        self.assertTrue(self.errors("profile_reconciliation"))
        self.db.execute("update dim_customer set city = 'Fabricated' where not is_unknown")
        self.assertTrue(self.errors("profile_provenance"))

    def test_provenance_detects_missing_crm_boundary(self):
        self.crm()
        self.crm(day=4, city="Nagpur")
        self.build()
        self.db.execute("delete from dim_customer where valid_from = 4")
        self.db.execute("update dim_customer set valid_to = null, is_current = true where valid_from = 1")
        self.assertTrue(self.errors("profile_provenance"))

    def test_interval_check_detects_overlap_and_wrong_key(self):
        self.crm()
        self.crm(day=4, city="Nagpur")
        self.build()
        self.db.execute("update dim_customer set valid_to = 6, customer_sk = 'bad' where valid_from = 1")
        self.assertTrue(self.errors("dimension_intervals"))
