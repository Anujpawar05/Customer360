import json
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from src.orchestration.local_validation import (
    MODE, inspect_manifest, parse_transformations, preflight, summarize,
    validate_config, validate_staged_batches,
)

CONF = {"mode": MODE, "identity_knowledge_cutoff_utc": "2026-12-17T12:00:00.000000Z"}


def plan(source, records=1, rejected=0):
    return {
        "source_system": source, "batch_id": source + "-batch",
        "expected_records": records, "rejected_records": rejected,
        "action": "COPY" if records else "SKIP_EMPTY",
        "copy_sql": "private copy statement",
    }


def sample_manifest():
    names = """
    stg_web_events stg_crm_customers stg_pos_transactions stg_mobile_events
    int_web_events int_crm_versions int_pos_transactions int_mobile_events
    int_identity_evidence int_identity_candidates int_identity_conflicts
    int_identity_decisions int_identity_periods int_identity_assignments
    bridge_customer_identity int_customer_profile_periods dim_channel dim_date
    dim_store dim_product dim_customer fact_events fact_transactions fact_sessions
    mart_customer_360 mart_customer_segments mart_customer_features
    """.split()
    mandatory = """
    assert_ingestion_audit_reconciliation assert_downstream_batch_state
    assert_raw_staging_reconciliation assert_staging_lineage
    assert_integration_key_reconciliation assert_identity_bridge_intervals
    assert_identity_bridge_reconciliation assert_customer_dimension_intervals
    assert_activity_fact_reconciliation assert_session_reconciliation
    assert_customer_360_coverage assert_customer_360_input_cutoffs
    assert_customer_360_reconciliation assert_customer_segment_coverage
    assert_customer_segment_inputs assert_customer_segment_reconciliation
    assert_customer_feature_coverage assert_customer_feature_inputs
    assert_customer_feature_reconciliation assert_mart_cohort_consistency
    """.split()
    nodes = {
        "model.customer360." + name: {"name": name, "resource_type": "model"}
        for name in names
    }
    for name, dependencies in {
        "mart_customer_360": ["dim_customer", "fact_events", "fact_transactions", "fact_sessions"],
        "mart_customer_segments": ["mart_customer_360", "fact_transactions"],
        "mart_customer_features": ["dim_customer", "fact_events", "fact_transactions"],
    }.items():
        nodes["model.customer360." + name].update(
            schema="MARTS", config={"materialized": "table"},
            depends_on={"nodes": ["model.customer360." + d for d in dependencies]},
        )
    nodes.update({
        "test.customer360." + name: {
            "name": name, "resource_type": "test", "config": {"severity": "ERROR"},
        }
        for name in mandatory + [f"test_{i}" for i in range(223)]
    })
    sources = {
        "source.customer360." + name: {}
        for name in ("raw.web_events", "raw.crm_customers", "raw.pos_transactions",
                     "raw.mobile_events", "audit.ingestion_batch_audit",
                     "audit.downstream_batch_audit")
    }
    return {"nodes": nodes, "sources": sources}


class TestLocalOrchestration(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.dbt = self.root / "fake-dbt-executable"
        self.dbt.touch()
        for directory in ("rees46/local_staging/manifests", "rees46/local_staging/raw"):
            (self.root / directory).mkdir(parents=True)
        for filename in ("infrastructure/snowflake/11_copy_into.sql", "dbt/dbt_project.yml"):
            p = self.root / filename
            p.parent.mkdir(parents=True, exist_ok=True)
            p.touch()
        self.plans = [plan(s) for s in ("web", "pos", "mobile", "crm")]

    def test_configuration_and_cutoff(self):
        self.assertEqual(validate_config(CONF), CONF)
        for conf in ({}, None, {**CONF, "mode": "LIVE"}, {**CONF, "extra": True},
                     {**CONF, "identity_knowledge_cutoff_utc": "2026-02-30T00:00:00.000000Z"},
                     {**CONF, "identity_knowledge_cutoff_utc": "2026-12-17T00:00:00+05:30"}):
            with self.subTest(conf=conf), self.assertRaises(ValueError):
                validate_config(conf)

    def test_preflight_missing_mount(self):
        self.assertEqual(preflight(CONF, self.root, self.dbt), CONF)
        (self.root / "rees46/local_staging/raw").rmdir()
        with self.assertRaises(RuntimeError):
            preflight(CONF, self.root, self.dbt)

    def test_preflight_rejects_wrong_dbt_mount_layout(self):
        (self.root / "dbt").rename(self.root / "dbt_project")
        with self.assertRaisesRegex(
            RuntimeError,
            r"Missing required file: dbt/dbt_project\.yml"
        ):
            preflight(CONF, self.root, self.dbt)

    def test_plan_determinism_and_small_metadata(self):
        self.plans[0] = plan("web", 0, 3)
        def fake(**kwargs):
            self.assertEqual(kwargs["root"], self.root / "rees46/local_staging")
            self.assertEqual(kwargs["template_path"], self.root / "infrastructure/snowflake/11_copy_into.sql")
            return self.plans
        a = validate_staged_batches(CONF, self.root, fake)
        self.plans.reverse()
        b = validate_staged_batches(CONF, self.root, fake)
        self.assertEqual(a, b)
        self.assertEqual((a["accepted_records"], a["rejected_records"], a["empty_batches"]), (3, 3, 1))
        self.assertEqual(a["batches"], 4)
        self.assertNotIn("private copy statement", json.dumps(a))
        self.assertEqual(a["warehouse_statements_executed"], 0)

    def test_plan_blocks_bad_inputs(self):
        for plans in (self.plans[:-1], self.plans + [self.plans[0]],
                      [plan("web", -1), *self.plans[1:]],
                      [{**self.plans[0], "action": "SKIP_LOADED"}, *self.plans[1:]]):
            with self.subTest(plans=plans), self.assertRaises(ValueError):
                validate_staged_batches(CONF, self.root, lambda **kw: plans)

    def test_cloud_configuration_blocks_before_planner(self):
        with self.assertRaises(ValueError):
            validate_staged_batches(
                {**CONF, "mode": "LIVE"}, self.root,
                lambda **kw: self.fail("Planner must not be called"),
            )

    def test_manifest_inventory_and_failure(self):
        manifest = sample_manifest()
        self.assertEqual(inspect_manifest(manifest),
                         {"sources": 6, "models": 27, "registered_data_tests": 243})
        manifest["nodes"]["test.customer360.test_0"]["config"]["severity"] = "warn"
        with self.assertRaises(ValueError):
            inspect_manifest(manifest)
        for node in ("test.customer360.assert_session_reconciliation", "model.customer360.fact_events"):
            manifest = sample_manifest()
            del manifest["nodes"][node]
            with self.assertRaises(ValueError):
                inspect_manifest(manifest)

    def test_manifest_rejects_missing_mart_and_quality_tests(self):
        for node in (
            "model.customer360.mart_customer_360",
            "model.customer360.mart_customer_segments",
            "model.customer360.mart_customer_features",
            "test.customer360.assert_mart_cohort_consistency",
            "test.customer360.assert_customer_feature_reconciliation",
            "test.customer360.test_0",
        ):
            manifest = sample_manifest()
            del manifest["nodes"][node]
            with self.subTest(node=node), self.assertRaises(ValueError):
                inspect_manifest(manifest)

    def test_manifest_rejects_mart_routing_materialization_and_dependencies(self):
        for change in (
            {"schema": "STAGING"},
            {"config": {"materialized": "view"}},
            {"depends_on": {"nodes": ["model.customer360.fact_sessions"]}},
        ):
            manifest = sample_manifest()
            manifest["nodes"]["model.customer360.mart_customer_features"].update(change)
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "Invalid mart registration"):
                inspect_manifest(manifest)

    def test_offline_parse_isolated_fresh_artifact(self):
        targets = []
        def fake(args, **kwargs):
            self.assertIn("parse", args)
            self.assertNotIn("run", args)
            self.assertNotIn("test", args)
            self.assertEqual(args[args.index("--target")+1], "offline")
            self.assertEqual(json.loads(args[args.index("--vars")+1]),
                             {"identity_knowledge_cutoff_utc": CONF["identity_knowledge_cutoff_utc"]})
            self.assertEqual(kwargs["env"]["DBT_SEND_ANONYMOUS_USAGE_STATS"], "false")
            self.assertNotIn("SNOWFLAKE_PASSWORD", kwargs["env"])
            self.assertTrue(kwargs["check"])
            profiles = Path(args[args.index("--profiles-dir")+1])
            self.assertNotEqual(profiles, self.root / "dbt")
            self.assertEqual(kwargs["cwd"], self.root / "dbt")
            self.assertEqual(
                Path(args[args.index("--project-dir") + 1]),
                self.root / "dbt"
            )
            target = Path(args[args.index("--target-path")+1])
            targets.append(target)
            target.mkdir()
            (target / "manifest.json").write_text(json.dumps(sample_manifest()))
        with patch("src.orchestration.local_validation.subprocess.run", side_effect=fake):
            result = parse_transformations(CONF, self.root, self.dbt)
        self.assertEqual(result["registered_data_tests"], 243)
        self.assertEqual(result["executed_data_tests"], 0)
        self.assertFalse(targets[0].exists())

    def test_parse_failure_and_missing_artifact(self):
        for error in (subprocess.CalledProcessError(1, ["dbt"]), None):
            with patch("src.orchestration.local_validation.subprocess.run", side_effect=error):
                with self.assertRaises((subprocess.CalledProcessError, FileNotFoundError)):
                    parse_transformations(CONF, self.root, self.dbt)

    def test_success_gate_cannot_mask_failure_or_cutoff_mismatch(self):
        plan_data = validate_staged_batches(CONF, self.root, lambda **kw: self.plans)
        parsed = {
            **CONF, **inspect_manifest(sample_manifest()), "status": "DBT_PARSE_VERIFIED",
            "warehouse_statements_executed": 0, "executed_data_tests": 0,
        }
        result = summarize(CONF, plan_data, parsed)
        self.assertEqual(result["status"], "LOCAL_DRY_RUN_VERIFIED")
        self.assertFalse(result["checkpoint_advanced"])
        self.assertFalse(result["publication_performed"])
        for bad in ({}, {**parsed, "status": "FAILED"},
                    {**parsed, "identity_knowledge_cutoff_utc": "other"},
                    {**parsed, "warehouse_statements_executed": 1}):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                summarize(CONF, plan_data, bad)


if __name__ == "__main__":
    unittest.main()
