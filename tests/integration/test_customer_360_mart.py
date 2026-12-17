"""Validate rendered mart SQL with independent synthetic SQLite fixtures."""
import hashlib
import sqlite3
import unittest
from pathlib import Path

from jinja2 import Environment, StrictUndefined

DBT = Path(__file__).resolve().parents[2] / "dbt_project"
UNKNOWN = hashlib.sha256(b"unknown:customer").hexdigest()
K = 10
TESTS = ("assert_customer_360_input_cutoffs", "assert_customer_360_coverage",
         "assert_customer_360_reconciliation")


class TestCustomer360Mart(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("sha2", 2, lambda s, _: hashlib.sha256(s.encode()).hexdigest())
        self.db.executescript("""
            create table dim_customer(customer_id, knowledge_cutoff, is_unknown,
                valid_from, valid_to, anchor_source, anchor_is_synthetic,
                city, loyalty_tier, profile_source, is_synthetic_profile);
            create table fact_events(customer_id, knowledge_cutoff, source_system,
                event_type, event_time, ingested_at);
            create table fact_sessions(customer_id, knowledge_cutoff, source_system,
                session_start, session_end, latest_ingested_at);
            create table fact_transactions(customer_id, knowledge_cutoff,
                transaction_id, quantity, line_amount, transaction_time, ingested_at);
        """)
        self.profile(UNKNOWN, unknown=True)

    def profile(self, key, start=1, end=None, city="A", unknown=False, cutoff=K):
        self.db.execute("insert into dim_customer values (?,?,?,?,?,?,?,?,?,?,?)",
                        (key, cutoff, unknown, None if unknown else start, end,
                         "unknown" if unknown else "crm", None if unknown else True,
                         None if unknown else city, None if unknown else "Gold",
                         None if unknown else "crm", None if unknown else True))

    def event(self, key, source="web", kind="view", when=3, arrived=4, cutoff=K):
        self.db.execute("insert into fact_events values (?,?,?,?,?,?)",
                        (key, cutoff, source, kind, when, arrived))

    def session(self, key, source="web", start=2, end=4, arrived=5, cutoff=K):
        self.db.execute("insert into fact_sessions values (?,?,?,?,?,?)",
                        (key, cutoff, source, start, end, arrived))

    def transaction(self, key, tx="T", units=2, amount=12.5, when=5, arrived=6, cutoff=K):
        self.db.execute("insert into fact_transactions values (?,?,?,?,?,?,?)",
                        (key, cutoff, tx, units, amount, when, arrived))

    def sql(self, path):
        text = (DBT / (path + ".sql")).read_text(encoding="utf-8-sig")
        return Environment(undefined=StrictUndefined).from_string(text).render(
            config=lambda **kw: "", ref=lambda name: name,
            identity_knowledge_cutoff=lambda: str(K))

    def build(self):
        self.db.execute("drop table if exists mart_customer_360")
        self.db.execute("create table mart_customer_360 as " +
                        self.sql("models/marts/mart_customer_360"))
        return {r["customer_id"]: dict(r) for r in self.db.execute("select * from mart_customer_360")}

    def errors(self, name):
        return self.db.execute(self.sql("tests/" + name)).fetchall()

    def assert_clean(self):
        for name in TESTS:
            self.assertFalse(self.errors(name), name)
        self.assertEqual(self.db.execute("select count(*) from mart_customer_360").fetchone()[0],
                         self.db.execute("select count(distinct customer_id) from mart_customer_360").fetchone()[0])

    def test_empty(self):
        self.assertEqual(self.build(), {})
        self.assert_clean()

    def test_zero_activity_current_customer(self):
        self.profile("a")
        row = self.build()["a"]
        self.assertEqual((row["web_event_count"], row["synthetic_pos_amount"]), (0, 0))
        self.assertIsNone(row["last_activity_at"])
        self.assertEqual(row["customer_status"], "CURRENT")
        self.assert_clean()

    def test_no_fact_fanout_and_distinct_transactions(self):
        self.profile("a")
        for kind in ("view", "cart", "purchase"):
            self.event("a", kind=kind)
        self.event("a", source="mobile", kind="purchase", when=9)
        self.session("a")
        self.session("a")
        self.session("a", source="mobile")
        self.transaction("a", tx="A")
        self.transaction("a", tx="A", amount=5)
        self.transaction("a", tx="B", amount=7.5)
        row = self.build()["a"]
        self.assertEqual((row["web_event_count"], row["web_purchase_count"], row["mobile_purchase_count"]), (3,1,1))
        self.assertEqual((row["web_session_count"], row["mobile_session_count"]), (2,1))
        self.assertEqual((row["pos_line_count"], row["pos_transaction_count"], row["pos_units"], row["synthetic_pos_amount"]), (3,2,6,25))
        self.assertEqual(row["last_activity_at"], 9)
        self.assert_clean()

    def test_half_open_profile_and_historical_anchor(self):
        self.profile("a", end=5, city="old")
        self.profile("a", start=5, city="new")
        self.profile("h", end=10)
        self.profile("inactive", end=10)
        self.event("h")
        rows = self.build()
        self.assertEqual(set(rows), {"a","h"})
        self.assertEqual(rows["a"]["city"], "new")
        self.assertEqual(rows["h"]["customer_status"], "HISTORICAL_ACTIVITY")
        self.assertIsNone(rows["h"]["city"])
        self.assert_clean()

    def test_unknown_bucket_not_customer_profile(self):
        self.event(UNKNOWN)
        self.transaction(UNKNOWN)
        row = self.build()[UNKNOWN]
        self.assertEqual((row["is_unknown"], row["customer_status"]), (1,"UNKNOWN"))
        self.assertIsNone(row["anchor_source"])
        self.assert_clean()

    def test_stale_and_future_inputs_block_quality_gate(self):
        self.profile("a", cutoff=9)
        self.event("a", cutoff=9)
        self.event("b", when=11)
        self.transaction("b", arrived=11)
        self.session("b", end=11)
        self.assertEqual(self.build(), {})
        self.assertEqual(len(self.errors(TESTS[0])), 5)

    def test_missing_and_tampered_measures_detected(self):
        self.profile("a")
        self.event("a")
        self.transaction("a")
        self.build()
        self.assert_clean()
        self.db.execute("update mart_customer_360 set web_event_count=8")
        self.assertTrue(self.errors(TESTS[2]))
        self.db.execute("update mart_customer_360 set city='wrong'")
        self.assertTrue(self.errors(TESTS[1]))
        self.db.execute("delete from mart_customer_360")
        self.assertTrue(self.errors(TESTS[1]))

    def test_rebuild_same_cutoff(self):
        self.profile("a")
        self.event("a")
        self.transaction("a")
        self.assertEqual(self.build(), self.build())
        self.assert_clean()


if __name__ == "__main__":
    unittest.main()
