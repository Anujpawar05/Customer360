"""Local synthetic demo generation and consumption contract."""
import csv
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from dashboards.power_bi.generate_demo import ROOT, SCOPE, build, export, summarize


class TestPowerBIDemo(unittest.TestCase):
    def test_cohorts_and_quality(self):
        data = build()
        manifest = summarize(data)
        self.assertEqual(manifest["scope"], SCOPE)
        self.assertEqual(len(manifest["quality_checks_passed"]), 10)
        self.assertEqual(manifest["row_counts"], {
            "mart_customer_360": 601, "mart_customer_segments": 600,
            "mart_customer_features": 560, "demo_customer": 600,
        })
        rows = data["demo_customer"]
        self.assertEqual(len({r["customer_id"] for r in rows}), 600)
        self.assertTrue(all(not r["is_unknown"] and r["demo_scope"] == SCOPE
                            for r in rows))
        for row in rows:
            self.assertEqual(row["feature_feature_key"] is not None,
                             row["customer_status"] == "CURRENT")
        self.assertEqual(len(manifest["report_metrics"]["segment_counts"]), 8)

    def test_fixed_report_metrics(self):
        metrics = summarize(build())["report_metrics"]
        expected = {
            "known_customers": 600, "current_customers": 560,
            "historical_activity_customers": 40, "active_customers": 520,
            "web_events": 846, "mobile_events": 704,
            "synthetic_pos_amount": "631394.50",
            "customer_attributed_pos_transactions": 502,
            "feature_eligible_customers": 560, "web_events_7d": 413,
            "mobile_events_7d": 352,
        }
        self.assertEqual({k: metrics[k] for k in expected}, expected)

    def test_export_hashes_and_reproducibility(self):
        with TemporaryDirectory() as tmp:
            a, b = Path(tmp) / "first", Path(tmp) / "second"
            first, second = export(a), export(b)
            self.assertEqual(first, second)
            self.assertEqual(json.loads((a / "demo_manifest.json").read_text()), first)
            for filename, digest in first["csv_sha256"].items():
                self.assertEqual(hashlib.sha256((a / filename).read_bytes()).hexdigest(), digest)
                self.assertEqual((a / filename).read_bytes(), (b / filename).read_bytes())
            with (a / "demo_customer.csv").open(encoding="utf-8", newline="") as handle:
                rows = list(csv.DictReader(handle))
            self.assertEqual(len(rows), 600)
            self.assertEqual({r["demo_scope"] for r in rows}, {SCOPE})
            with self.assertRaises(FileExistsError):
                export(a)

    def test_repository_output_rejected(self):
        with self.assertRaises(ValueError):
            export(ROOT / "not-a-real-demo-output")


if __name__ == "__main__":
    unittest.main()
