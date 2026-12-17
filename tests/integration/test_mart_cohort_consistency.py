"""Exercise the actual cross-mart SQL on synthetic local fixtures."""
from pathlib import Path
import sqlite3
import unittest

from jinja2 import Environment, StrictUndefined


ROOT = Path(__file__).resolve().parents[2]
K = "2026-12-17 12:00:00.000000"
FIELDS = [
    f"{channel}_{kind}"
    for channel in ("web", "mobile")
    for kind in ("event", "view", "cart", "purchase", "session")
] + ["pos_line", "pos_transaction", "pos_units", "synthetic_pos_amount"]


class TestMartCohortConsistency(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        env = Environment(undefined=StrictUndefined)
        self.sql = env.from_string(
            (ROOT / "dbt_project/tests/assert_mart_cohort_consistency.sql")
            .read_text(encoding="utf-8")
        ).render(config=lambda **kwargs: "", ref=lambda name: name)
        base = ["customer_id", "knowledge_cutoff", "customer_status", "last_activity_at"]
        dims = [f"{field}_count" for field in FIELDS if field not in (
            "pos_units", "synthetic_pos_amount"
        )] + ["pos_units", "synthetic_pos_amount"]
        segment = [
            "web_event_count", "mobile_event_count", "digital_cart_event_count",
            "digital_purchase_event_count", "pos_line_count", "pos_transaction_count",
            "synthetic_pos_amount",
        ]
        feature = [
            f"{field}_{window}"
            for field in FIELDS for window in ("7d", "30d", "lifetime")
        ]
        self.tables = {
            "mart_customer_360": base + ["is_unknown"] + dims,
            "mart_customer_segments": base + segment,
            "mart_customer_features": ["customer_id", "knowledge_cutoff", "feature_cutoff",
                                       "last_activity_at"] + feature,
        }
        for table, columns in self.tables.items():
            self.db.execute(f"create table {table} ({', '.join(columns)})")

    def put(self, table, customer, **overrides):
        columns = self.tables[table]
        row = dict.fromkeys(columns, 0)
        row.update(customer_id=customer, knowledge_cutoff=K, last_activity_at=None)
        if "customer_status" in row:
            row["customer_status"] = "CURRENT"
        if "feature_cutoff" in row:
            row["feature_cutoff"] = K
        row.update(overrides)
        self.db.execute(
            f"insert into {table} values ({','.join('?' for _ in columns)})",
            [row[c] for c in columns],
        )

    def valid(self):
        self.put("mart_customer_360", "current", web_event_count=2, web_view_count=2,
                 last_activity_at=K)
        self.put("mart_customer_segments", "current", web_event_count=2, last_activity_at=K)
        # Exact-K event omitted by features; session ownership need not agree.
        self.put("mart_customer_features", "current", web_event_lifetime=1,
                 web_view_lifetime=1, web_session_lifetime=1, last_activity_at="2026-12-01")
        self.put("mart_customer_360", "historical", customer_status="HISTORICAL_ACTIVITY")
        self.put("mart_customer_segments", "historical", customer_status="HISTORICAL_ACTIVITY")
        self.put("mart_customer_360", "unknown", customer_status="UNKNOWN", is_unknown=1)

    def failures(self):
        return set(self.db.execute(self.sql).fetchall())

    def test_valid_and_empty_cohorts(self):
        self.assertEqual(self.failures(), set())
        self.valid()
        self.assertEqual(self.failures(), set())

    def test_missing_and_unexpected_segments(self):
        self.valid()
        self.db.execute("delete from mart_customer_segments where customer_id='historical'")
        self.put("mart_customer_segments", "unknown")
        self.put("mart_customer_segments", "orphan")
        self.assertEqual(self.failures(), {
            ("SEGMENT_COHORT_OR_METRICS", x) for x in ("historical", "unknown", "orphan")
        })

    def test_missing_and_unexpected_features(self):
        self.valid()
        self.db.execute("delete from mart_customer_features")
        for customer in ("historical", "unknown", "orphan"):
            self.put("mart_customer_features", customer)
        self.assertEqual(self.failures(), {
            ("FEATURE_COHORT_OR_METRICS", x)
            for x in ("current", "historical", "unknown", "orphan")
        })

    def test_incompatible_cutoff_and_segment_metrics(self):
        self.valid()
        self.db.execute("update mart_customer_segments set web_event_count=3 where customer_id='current'")
        self.db.execute("update mart_customer_features set feature_cutoff='2027-01-01'")
        self.assertEqual(self.failures(), {
            ("SEGMENT_COHORT_OR_METRICS", "current"), ("FEATURE_COHORT_OR_METRICS", "current")
        })

    def test_feature_lifetime_bound(self):
        self.valid()
        self.db.execute("update mart_customer_features set web_event_lifetime=3")
        self.assertEqual(self.failures(), {("FEATURE_COHORT_OR_METRICS", "current")})

    def test_negative_null_and_nonmonotonic_windows(self):
        self.valid()
        for field, value in (("pos_units_7d", -1), ("pos_units_30d", None),
                             ("pos_units_30d", 2)):
            with self.subTest(field=field, value=value):
                self.db.execute(f"update mart_customer_features set {field}=?", (value,))
                self.assertEqual(self.failures(), {("FEATURE_WINDOW_MONOTONICITY", "current")})
                self.db.execute(f"update mart_customer_features set {field}=0")


if __name__ == "__main__":
    unittest.main()
