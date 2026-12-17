"""Synthetic SQL fixtures for exclusive customer segmentation and POS RFM measures."""
import datetime as dt
import sqlite3
import unittest
from pathlib import Path

from jinja2 import Environment, StrictUndefined

DBT = Path(__file__).resolve().parents[2] / "dbt_project"
K = "2026-12-17T00:00:00"


def day_diff(unit, start, end):
    assert unit == "day"
    if start is None or end is None:
        return None
    return (dt.date.fromisoformat(end[:10]) - dt.date.fromisoformat(start[:10])).days


class TestCustomerSegments(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("datediff", 3, day_diff)
        self.db.executescript("""
            create table mart_customer_360(customer_id, knowledge_cutoff,
                is_unknown, customer_status, web_event_count, mobile_event_count,
                web_cart_count, mobile_cart_count, web_purchase_count, mobile_purchase_count,
                pos_line_count, pos_transaction_count, synthetic_pos_amount, last_activity_at);
            create table fact_transactions(customer_id, knowledge_cutoff,
                transaction_time, ingested_at);
        """)

    def add(self, key, web=0, mobile=0, web_cart=0, mobile_cart=0,
            web_purchase=0, mobile_purchase=0, pos=0, lines=None, amount=None,
            when="2019-10-05T10:00:00", last_pos=None, unknown=False,
            status="CURRENT", cutoff=K):
        lines = pos if lines is None else lines
        amount = pos * 10 if amount is None else amount
        active = web + mobile + lines > 0
        if unknown:
            status = "UNKNOWN"
        self.db.execute("insert into mart_customer_360 values (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (key, cutoff, unknown, status, web, mobile,
                         web_cart, mobile_cart, web_purchase, mobile_purchase,
                         lines, pos, amount, when if active else None))
        if pos:
            self.db.execute("insert into fact_transactions values (?,?,?,?)",
                            (key, cutoff, last_pos or when, cutoff))

    def sql(self, relative):
        text = (DBT / (relative + ".sql")).read_text(encoding="utf-8-sig")
        return Environment(undefined=StrictUndefined).from_string(text).render(
            config=lambda **kw: "", ref=lambda name: name,
            identity_knowledge_cutoff=lambda: "'" + K + "'")

    def build(self):
        self.db.execute("drop table if exists mart_customer_segments")
        self.db.execute("create table mart_customer_segments as " +
                        self.sql("models/marts/mart_customer_segments"))
        return {r["customer_id"]: dict(r) for r in self.db.execute("select * from mart_customer_segments")}

    def errors(self, name):
        return self.db.execute(self.sql("tests/assert_customer_segment_" + name)).fetchall()

    def assert_clean(self):
        for name in ("inputs", "coverage", "reconciliation"):
            self.assertFalse(self.errors(name), name)
        total, distinct = self.db.execute("select count(*), count(distinct customer_id) "
                                         "from mart_customer_segments").fetchone()
        self.assertEqual(total, distinct)

    def test_empty(self):
        self.assertEqual(self.build(), {})
        self.assert_clean()

    def test_exclusive_segment_rules(self):
        self.add("hist", web=3, mobile=1, status="HISTORICAL_ACTIVITY")
        self.add("none")
        self.add("omni", web=1, pos=2)
        self.add("repeat", pos=2)
        self.add("single", pos=1, lines=3)
        self.add("purchase", mobile=2, mobile_purchase=1, mobile_cart=1)
        self.add("cart", web=2, web_cart=1)
        self.add("browse", mobile=2)
        self.assertEqual(
            {k: v["primary_segment"] for k, v in self.build().items()},
            {"hist": "HISTORICAL_ACTIVITY", "none": "NO_OBSERVED_ACTIVITY",
             "omni": "OMNICHANNEL", "repeat": "POS_REPEAT", "single": "POS_SINGLE",
             "purchase": "DIGITAL_PURCHASE_EVENT", "cart": "DIGITAL_CART",
             "browse": "DIGITAL_BROWSE"})
        self.assert_clean()

    def test_unknown_excluded_from_reference_and_cohort(self):
        self.add("known", web=1, when="2019-10-10T00:00:00")
        self.add("unresolved", web=1, when="2019-10-31T12:00:00", unknown=True)
        rows = self.build()
        self.assertEqual(set(rows), {"known"})
        self.assertEqual(rows["known"]["activity_recency_days"], 0)
        self.assertEqual(rows["known"]["observation_reference_at"], "2019-10-10T00:00:00")
        self.assert_clean()

    def test_recency_separates_activity_and_pos(self):
        self.add("a", web=1, pos=2, amount=33.25, when="2019-10-15T22:00:00",
                 last_pos="2019-10-10T23:59:00")
        self.add("b", web=1, when="2019-10-16T00:00:00")
        self.add("c")
        rows = self.build()
        self.assertEqual((rows["a"]["activity_recency_days"], rows["a"]["pos_recency_days"]), (1,6))
        self.assertEqual((rows["a"]["pos_transaction_count"], rows["a"]["synthetic_pos_amount"]), (2,33.25))
        self.assertIsNone(rows["b"]["pos_recency_days"])
        self.assertIsNone(rows["c"]["activity_recency_days"])
        self.assert_clean()

    def test_all_zero_activity_null_reference(self):
        self.add("a")
        self.add("b")
        for row in self.build().values():
            self.assertIsNone(row["observation_reference_at"])
            self.assertIsNone(row["activity_recency_days"])
        self.assert_clean()

    def test_stale_and_future_input_detection(self):
        self.add("stale", web=1, cutoff="2026-12-16T00:00:00")
        self.add("future", pos=1, when="2027-01-01T00:00:00")
        self.assertEqual(self.build(), {})
        self.assertEqual(len(self.errors("inputs")), 3)

    def test_quality_gate_detects_tampering(self):
        self.add("a", web=1)
        self.add("b", pos=1)
        self.build()
        self.assert_clean()
        self.db.execute("update mart_customer_segments set primary_segment='OMNICHANNEL' where customer_id='a'")
        self.assertTrue(self.errors("reconciliation"))
        self.db.execute("delete from mart_customer_segments where customer_id='b'")
        self.assertTrue(self.errors("coverage"))

    def test_repeat_same_cutoff(self):
        self.add("a", web=1, mobile=1, pos=1)
        self.assertEqual(self.build(), self.build())
        self.assert_clean()


if __name__ == "__main__":
    unittest.main()
