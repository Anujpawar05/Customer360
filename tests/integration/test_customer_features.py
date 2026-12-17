"""Point-in-time feature SQL fixtures; SQLite/Jinja, not Snowflake execution."""
import datetime as dt
import hashlib
import sqlite3
import unittest
from pathlib import Path

from jinja2 import Environment, StrictUndefined

DBT = Path(__file__).resolve().parents[2] / "dbt_project"
K = "2026-12-17T00:00:00"
UNKNOWN = "unknown"


def dateadd(unit, days, time):
    assert unit == "day"
    return (dt.datetime.fromisoformat(time) + dt.timedelta(days=days)).isoformat()


def datediff(unit, start, end):
    assert unit == "day"
    if start is None or end is None:
        return None
    return (dt.date.fromisoformat(end[:10]) - dt.date.fromisoformat(start[:10])).days


class TestCustomerFeatures(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("sha2", 2, lambda value, _: hashlib.sha256(value.encode()).hexdigest())
        self.db.create_function("to_char", 2, lambda time, _: dt.datetime.fromisoformat(time).strftime("%Y%m%d%H%M%S%f"))
        self.db.create_function("dateadd", 3, dateadd)
        self.db.create_function("datediff", 3, datediff)
        self.db.executescript("""
            create table dim_customer(customer_id, knowledge_cutoff, is_unknown, valid_from, valid_to);
            create table fact_events(event_key, customer_id, knowledge_cutoff, source_system,
                event_type, event_time, ingested_at, source_customer_id, source_session_id);
            create table fact_transactions(customer_id, knowledge_cutoff, transaction_id,
                quantity, line_amount, transaction_time, ingested_at);
        """)
        self.counter = 0

    def customer(self, key, start="2019-01-01T00:00:00", end=None, cutoff=K, unknown=False):
        self.db.execute("insert into dim_customer values (?,?,?,?,?)", (key, cutoff, unknown, start, end))

    def event(self, key, when="2026-12-16T10:00:00", available=K, source="web",
              kind="view", owner="owner", session="s", cutoff=K):
        self.counter += 1
        self.db.execute("insert into fact_events values (?,?,?,?,?,?,?,?,?)",
                        (str(self.counter), key, cutoff, source, kind, when, available, owner, session))

    def pos(self, key, when="2026-12-16T10:00:00", available=K, tx="A", units=2, amount=12.5, cutoff=K):
        self.db.execute("insert into fact_transactions values (?,?,?,?,?,?,?)",
                        (key, cutoff, tx, units, amount, when, available))

    def sql(self, relative):
        text = (DBT / (relative + ".sql")).read_text(encoding="utf-8-sig")
        return Environment(undefined=StrictUndefined).from_string(text).render(
            config=lambda **kw: "", ref=lambda name: name, execute=False,
            identity_knowledge_cutoff=lambda: "'" + K + "'")

    def build(self):
        self.db.execute("drop table if exists mart_customer_features")
        self.db.execute("create table mart_customer_features as " +
                        self.sql("models/marts/mart_customer_features"))
        return {r["customer_id"]: dict(r) for r in self.db.execute("select * from mart_customer_features")}

    def errors(self, name):
        return self.db.execute(self.sql("tests/assert_customer_feature_" + name)).fetchall()

    def assert_clean(self):
        for name in ("inputs", "coverage", "reconciliation"):
            self.assertFalse(self.errors(name), name)
        n, distinct = self.db.execute("select count(*), count(distinct feature_key) from mart_customer_features").fetchone()
        self.assertEqual(n, distinct)

    def test_empty_and_zero_activity(self):
        self.assertEqual(self.build(), {})
        self.customer("a")
        row = self.build()["a"]
        self.assertEqual((row["web_event_lifetime"], row["pos_transaction_30d"]), (0,0))
        self.assertIsNone(row["activity_recency_days"])
        self.assert_clean()

    def test_event_window_edges_and_exact_cutoff_exclusion(self):
        self.customer("a")
        self.event("a", "2026-11-17T00:00:00", session="30")
        self.event("a", "2026-11-16T23:59:59", session="old")
        self.event("a", "2026-12-10T00:00:00", session="7")
        self.event("a", "2026-12-09T23:59:59", session="8")
        self.event("a", K, session="at")
        r = self.build()["a"]
        self.assertEqual((r["web_event_7d"], r["web_event_30d"], r["web_event_lifetime"]), (1,3,4))
        self.assertEqual((r["web_session_7d"],r["web_session_30d"],r["web_session_lifetime"]), (1,3,4))
        self.assert_clean()

    def test_actual_availability_excludes_late_records(self):
        self.customer("a")
        self.event("a", "2019-10-05T00:00:00", available=K)
        self.event("a", available="2026-12-18T00:00:00")
        self.pos("a", available="2026-12-18T00:00:00")
        r = self.build()["a"]
        self.assertEqual((r["web_event_lifetime"],r["web_event_30d"],r["pos_line_lifetime"]), (1,0,0))
        self.assertEqual(r["latest_activity_ingested_at"], K)
        self.assertEqual(len(self.errors("inputs")),2)

    def test_stale_identity_cutoff_blocks_features(self):
        self.customer("stale", cutoff="2026-12-16T00:00:00")
        self.event("stale", cutoff="2026-12-16T00:00:00")
        self.customer("current")
        self.event("current", cutoff="2026-12-16T00:00:00")
        rows = self.build()
        self.assertEqual(set(rows), {"current"})
        self.assertEqual(rows["current"]["web_event_lifetime"],0)
        self.assertEqual(len(self.errors("inputs")),3)

    def test_pos_windows_counts_and_amount_no_fanout(self):
        self.customer("a")
        self.event("a", kind="cart")
        self.event("a", kind="purchase", source="mobile")
        self.pos("a", tx="A")
        self.pos("a", tx="A", units=1, amount=5)
        self.pos("a", tx="B", when="2026-12-01T00:00:00", amount=7.5)
        self.pos("a", tx="C", when=K)
        r = self.build()["a"]
        self.assertEqual((r["pos_line_7d"],r["pos_transaction_7d"],r["pos_units_7d"],r["synthetic_pos_amount_7d"]), (2,1,3,17.5))
        self.assertEqual((r["pos_transaction_30d"],r["synthetic_pos_amount_lifetime"]), (2,25))
        self.assertEqual((r["web_cart_7d"],r["mobile_purchase_7d"]), (1,1))
        self.assert_clean()

    def test_recompute_session_ownership_excluding_cutoff_event(self):
        self.customer("a")
        self.customer("b")
        self.event("a", owner="a", session="s")
        self.event("b", when=K, owner="b", session="s")
        self.event("a", owner="a", session="ambiguous")
        self.event("b", owner="b", session="ambiguous")
        self.event("a", owner=None, session="missing")
        self.event("a", source="mobile", owner="a", session="s")
        r = self.build()
        self.assertEqual((r["a"]["web_session_lifetime"],r["a"]["mobile_session_lifetime"],r["b"]["web_session_lifetime"]), (1,1,0))
        self.assert_clean()

    def test_session_attributed_first_event_and_last_observed_window(self):
        self.customer("a")
        self.customer("b")
        self.event("a", "2026-11-01T00:00:00", owner="same")
        self.event("b", "2026-12-16T00:00:00", owner="same")
        r = self.build()
        self.assertEqual((r["a"]["web_session_7d"],r["b"]["web_session_7d"]), (1,0))
        self.assert_clean()

    def test_unknown_historical_and_future_dimension_excluded(self):
        self.customer("current")
        self.customer(UNKNOWN, unknown=True)
        self.customer("closed",end=K)
        self.customer("future",start="2026-12-18T00:00:00")
        for key in (UNKNOWN,"closed","future"):
            self.event(key)
        self.assertEqual(set(self.build()), {"current"})
        self.assertTrue(self.errors("inputs"))

    def test_corruption_detected_and_rebuild_stable(self):
        self.customer("a")
        self.event("a")
        self.pos("a")
        self.assertEqual(self.build(),self.build())
        self.assert_clean()
        self.db.execute("update mart_customer_features set web_event_7d=99")
        self.assertTrue(self.errors("reconciliation"))
        self.db.execute("update mart_customer_features set latest_activity_ingested_at='2027-01-01'")
        self.assertTrue(self.errors("coverage"))
        self.db.execute("delete from mart_customer_features")
        self.assertTrue(self.errors("coverage"))


if __name__ == "__main__":
    unittest.main()
