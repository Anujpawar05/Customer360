import ast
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

    def test_dag_static_configuration_and_wiring(self):
        """Static AST check of DAG metadata, timeouts, lazy imports, and TaskFlow wiring."""
        dag_path = (
            Path(__file__).resolve().parents[2]
            / "airflow" / "dags" / "customer360_batch_pipeline.py"
        )
        tree = ast.parse(dag_path.read_text(encoding="utf-8"), filename=str(dag_path))

        # No top-level src.* imports at DAG discovery time.
        for node in tree.body:
            if isinstance(node, ast.Import):
                for alias in node.names:
                    self.assertFalse(alias.name.startswith("src"))
            elif isinstance(node, ast.ImportFrom) and node.module:
                self.assertFalse(node.module.startswith("src"))

        dag_fn = next(
            n for n in tree.body
            if isinstance(n, ast.FunctionDef) and n.name == "customer360_batch_pipeline"
        )
        dag_dec = dag_fn.decorator_list[0]
        self.assertIsInstance(dag_dec, ast.Call)
        dag_kwargs = {kw.arg: kw.value for kw in dag_dec.keywords}
        self.assertEqual(ast.literal_eval(dag_kwargs["dag_id"]), "customer360_batch_pipeline")
        self.assertIs(ast.literal_eval(dag_kwargs["schedule"]), None)
        self.assertIs(ast.literal_eval(dag_kwargs["catchup"]), False)
        self.assertEqual(ast.literal_eval(dag_kwargs["max_active_runs"]), 1)
        self.assertEqual(ast.literal_eval(dag_kwargs["max_active_tasks"]), 1)
        self.assertEqual(ast.literal_eval(dag_kwargs["default_args"]), {"retries": 0})

        tasks = [n for n in dag_fn.body if isinstance(n, ast.FunctionDef)]
        self.assertEqual(
            [t.name for t in tasks],
            ["preflight", "validate_staged_batches", "parse_transformations", "confirm_dry_run"],
        )
        expected_timeouts = {
            "preflight": 2,
            "validate_staged_batches": 15,
            "parse_transformations": 5,
            "confirm_dry_run": 2,
        }
        for task_fn in tasks:
            dec = task_fn.decorator_list[0]
            self.assertIsInstance(dec, ast.Call)
            kw = {item.arg: item.value for item in dec.keywords}
            self.assertIs(ast.literal_eval(kw["multiple_outputs"]), False)
            timeout_call = kw["execution_timeout"]
            self.assertIsInstance(timeout_call, ast.Call)
            self.assertEqual(timeout_call.func.id, "timedelta")
            self.assertEqual(
                {k.arg: ast.literal_eval(k.value) for k in timeout_call.keywords},
                {"minutes": expected_timeouts[task_fn.name]},
            )

        # parse_transformations wrapper explicitly guards on plan["status"] == "PLAN_VERIFIED".
        parse_task = next(t for t in tasks if t.name == "parse_transformations")
        guards = [n for n in parse_task.body if isinstance(n, ast.If)]
        self.assertTrue(
            any(
                "PLAN_VERIFIED" in ast.dump(g.test)
                and any(isinstance(s, ast.Raise) for s in g.body)
                for g in guards
            )
        )

        # Exact TaskFlow dependency edges via positional arguments.
        wiring = [
            stmt for stmt in dag_fn.body
            if isinstance(stmt, (ast.Assign, ast.Expr))
        ]
        calls = []
        for stmt in wiring:
            val = stmt.value
            self.assertIsInstance(val, ast.Call)
            calls.append((
                val.func.id,
                [arg.id for arg in val.args],
            ))
        self.assertEqual(
            calls,
            [
                ("preflight", []),
                ("validate_staged_batches", ["settings"]),
                ("parse_transformations", ["settings", "plan"]),
                ("confirm_dry_run", ["settings", "plan", "parsed"]),
            ],
        )

    def test_missing_or_none_conf_rejected_and_invalid_plan_blocked(self):
        for bad_conf in (None, {}):
            with self.subTest(bad_conf=bad_conf):
                with self.assertRaises(ValueError):
                    preflight(bad_conf, self.root, self.dbt)
                with self.assertRaises(ValueError):
                    validate_staged_batches(
                        bad_conf, self.root,
                        lambda **kw: self.fail("Planner must not be called"),
                    )
                with patch("src.orchestration.local_validation.subprocess.run") as mocked:
                    with self.assertRaises(ValueError):
                        parse_transformations(bad_conf, self.root, self.dbt)
                    mocked.assert_not_called()

        plan_data = validate_staged_batches(CONF, self.root, lambda **kw: self.plans)
        parsed = {
            **CONF, **inspect_manifest(sample_manifest()), "status": "DBT_PARSE_VERIFIED",
            "warehouse_statements_executed": 0, "executed_data_tests": 0,
        }
        for bad_plan in ({**plan_data, "status": "FAILED"}, {"status": "ERROR"}, {}):
            with self.subTest(bad_plan=bad_plan), self.assertRaises(ValueError):
                summarize(CONF, bad_plan, parsed)

    def test_parse_timeout_cleans_up_temp_dir(self):
        seen_paths = []

        def fake_timeout(args, **kwargs):
            seen_paths.append(Path(args[args.index("--profiles-dir") + 1]))
            seen_paths.append(Path(args[args.index("--target-path") + 1]))
            raise subprocess.TimeoutExpired(cmd=args, timeout=180)

        with patch("src.orchestration.local_validation.subprocess.run", side_effect=fake_timeout):
            with self.assertRaises(subprocess.TimeoutExpired):
                parse_transformations(CONF, self.root, self.dbt)

        self.assertEqual(len(seen_paths), 2)
        for path in seen_paths:
            self.assertFalse(path.exists())

    def test_parse_malformed_manifest_cleans_up_temp_dir(self):
        seen_paths = []

        def fake_corrupt_manifest(args, **kwargs):
            profiles = Path(args[args.index("--profiles-dir") + 1])
            target = Path(args[args.index("--target-path") + 1])
            seen_paths.extend([profiles, target])
            target.mkdir()
            (target / "manifest.json").write_text("{not valid json", encoding="utf-8")

        with patch(
            "src.orchestration.local_validation.subprocess.run",
            side_effect=fake_corrupt_manifest,
        ):
            with self.assertRaises(json.JSONDecodeError):
                parse_transformations(CONF, self.root, self.dbt)

        self.assertEqual(len(seen_paths), 2)
        for path in seen_paths:
            self.assertFalse(path.exists())

        plan_data = validate_staged_batches(CONF, self.root, lambda **kw: self.plans)
        with self.assertRaises(ValueError):
            summarize(CONF, plan_data, {"status": "FAILED"})

    def test_compose_mounts_read_only_and_localhost_binding(self):
        compose_path = Path(__file__).resolve().parents[2] / "docker-compose.yml"
        text = compose_path.read_text(encoding="utf-8")
        for expected_line in (
            "- ./airflow/dags:/opt/airflow/dags:ro",
            "- ./airflow/plugins:/opt/airflow/plugins:ro",
            "- ./dbt_project:/opt/customer360/dbt:ro",
            "- ./src:/opt/customer360/src:ro",
            "- ./infrastructure:/opt/customer360/infrastructure:ro",
            "- ./rees46/local_staging:/opt/customer360/rees46/local_staging:ro",
            '- "127.0.0.1:8081:8080"',
            'AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS: "false"',
        ):
            self.assertIn(expected_line, text)
        self.assertNotRegex(text, r"\./dbt_project:/opt/customer360/dbt\s*($|#)")


if __name__ == "__main__":
    unittest.main()
