"""Read-only orchestration of committed local batches and dbt registration."""
from collections import Counter
from datetime import datetime
import hashlib
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DBT = Path("/home/airflow/dbt-venv/bin/dbt")
MODE = "LOCAL_DRY_RUN"
SOURCES = {"web", "crm", "pos", "mobile"}

OFFLINE_PROFILE = """customer360:
  target: offline
  outputs:
    offline:
      type: snowflake
      account: placeholder
      user: placeholder
      password: placeholder
      role: C360_TRANSFORM
      warehouse: PLACEHOLDER_WH
      database: CUSTOMER360
      schema: STAGING
      threads: 2
"""


def validate_config(conf):
    """Reject all nonlocal execution and require a pinned UTC cutoff."""
    if not isinstance(conf, dict) or set(conf) != {
        "mode", "identity_knowledge_cutoff_utc"
    } or conf["mode"] != MODE:
        raise ValueError("Only explicit LOCAL_DRY_RUN configuration is supported")
    cutoff = conf["identity_knowledge_cutoff_utc"]
    if not isinstance(cutoff, str) or not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}Z",
        cutoff,
    ):
        raise ValueError("Cutoff must be UTC ISO-8601 with six fractional digits")
    datetime.strptime(cutoff, "%Y-%m-%dT%H:%M:%S.%fZ")
    return {"mode": MODE, "identity_knowledge_cutoff_utc": cutoff}


def preflight(conf, root=PROJECT_ROOT, dbt=DBT):
    settings = validate_config(conf)
    root = Path(root)
    for relative in (
        "rees46/local_staging/manifests",
        "rees46/local_staging/raw",
    ):
        if not (root / relative).is_dir():
            raise RuntimeError(f"Missing required directory: {relative}")
    for relative in (
        "infrastructure/snowflake/11_copy_into.sql",
        "dbt/dbt_project.yml",
    ):
        if not (root / relative).is_file():
            raise RuntimeError(f"Missing required file: {relative}")
    if not Path(dbt).is_file():
        raise RuntimeError("Locked dbt executable unavailable")
    return settings


def validate_staged_batches(conf, root=PROJECT_ROOT, planner=None):
    settings = validate_config(conf)
    root = Path(root)
    if planner is None:
        from src.ingestion.warehouse_planner import build_load_plan
        planner = build_load_plan
    plans = planner(
        root=root / "rees46/local_staging",
        template_path=root / "infrastructure/snowflake/11_copy_into.sql",
    )
    seen = set()
    by_source = Counter()
    counts = Counter()
    accepted = rejected = 0
    for plan in plans:
        source = plan["source_system"]
        key = (source, plan["batch_id"])
        if source not in SOURCES or key in seen:
            raise ValueError("Unexpected source or duplicate batch")
        seen.add(key)
        records = plan["expected_records"]
        rejects = plan["rejected_records"]
        if (
            type(records) is not int or records < 0
            or type(rejects) is not int or rejects < 0
        ):
            raise ValueError("Invalid plan record counts")
        expected_action = "COPY" if records else "SKIP_EMPTY"
        if plan["action"] != expected_action:
            raise ValueError("Unexpected dry-run action")
        by_source[source] += 1
        counts[expected_action] += 1
        accepted += records
        rejected += rejects
    if set(by_source) != SOURCES:
        raise ValueError("Committed batches required for all four sources")

    canonical = json.dumps(
        sorted(plans, key=lambda p: (p["source_system"], p["batch_id"])),
        sort_keys=True, separators=(",", ":"), allow_nan=False,
    )
    return {
        **settings,
        "status": "PLAN_VERIFIED",
        "batches": len(plans),
        "batches_by_source": dict(sorted(by_source.items())),
        "accepted_records": accepted,
        "rejected_records": rejected,
        "copy_operations_planned": counts["COPY"],
        "empty_batches": counts["SKIP_EMPTY"],
        "plan_sha256": hashlib.sha256(canonical.encode("utf-8")).hexdigest(),
        "warehouse_statements_executed": 0,
    }


def inspect_manifest(manifest):
    models = {
        n["name"]: n for n in manifest["nodes"].values()
        if n["resource_type"] == "model"
    }
    tests = [
        n for n in manifest["nodes"].values()
        if n["resource_type"] == "test"
    ]
    expected_sources = {
        "source.customer360.raw.web_events",
        "source.customer360.raw.crm_customers",
        "source.customer360.raw.pos_transactions",
        "source.customer360.raw.mobile_events",
        "source.customer360.audit.ingestion_batch_audit",
        "source.customer360.audit.downstream_batch_audit",
    }
    expected_models = {
        "stg_web_events", "stg_crm_customers", "stg_pos_transactions",
        "stg_mobile_events", "int_web_events", "int_crm_versions",
        "int_pos_transactions", "int_mobile_events", "int_identity_evidence",
        "int_identity_candidates", "int_identity_conflicts",
        "int_identity_decisions", "int_identity_periods", "int_identity_assignments",
        "bridge_customer_identity", "int_customer_profile_periods",
        "dim_channel", "dim_date", "dim_store", "dim_product", "dim_customer",
        "fact_events", "fact_transactions", "fact_sessions",
        "mart_customer_360", "mart_customer_segments", "mart_customer_features",
    }
    mart_dependencies = {
        "mart_customer_360": {"dim_customer", "fact_events", "fact_transactions", "fact_sessions"},
        "mart_customer_segments": {"mart_customer_360", "fact_transactions"},
        "mart_customer_features": {"dim_customer", "fact_events", "fact_transactions"},
    }
    required_tests = {
        "assert_ingestion_audit_reconciliation", "assert_downstream_batch_state",
        "assert_raw_staging_reconciliation", "assert_staging_lineage",
        "assert_integration_key_reconciliation", "assert_identity_bridge_intervals",
        "assert_identity_bridge_reconciliation", "assert_customer_dimension_intervals",
        "assert_activity_fact_reconciliation", "assert_session_reconciliation",
        "assert_customer_360_coverage", "assert_customer_360_input_cutoffs",
        "assert_customer_360_reconciliation", "assert_customer_segment_coverage",
        "assert_customer_segment_inputs", "assert_customer_segment_reconciliation",
        "assert_customer_feature_coverage", "assert_customer_feature_inputs",
        "assert_customer_feature_reconciliation", "assert_mart_cohort_consistency",
    }
    if not expected_sources <= set(manifest["sources"]):
        raise ValueError("Missing mandatory dbt source")
    if not expected_models <= set(models):
        raise ValueError("Missing mandatory dbt model")
    for name, dependencies in mart_dependencies.items():
        node = models[name]
        if (
            node.get("schema", "").upper() != "MARTS"
            or node.get("config", {}).get("materialized") != "table"
            or set(node.get("depends_on", {}).get("nodes", [])) != {
                "model.customer360." + dependency for dependency in dependencies
            }
        ):
            raise ValueError(f"Invalid mart registration: {name}")
    if not required_tests <= {n["name"] for n in tests}:
        raise ValueError("Missing mandatory dbt data test")
    if len(tests) < 243 or any(
        n["config"]["severity"].lower() != "error" for n in tests
    ):
        raise ValueError("Mandatory dbt test registration weakened")
    return {
        "sources": len(manifest["sources"]),
        "models": len(models),
        "registered_data_tests": len(tests),
    }


def parse_transformations(conf, root=PROJECT_ROOT, dbt=DBT):
    settings = validate_config(conf)
    project = Path(root) / "dbt"
    with TemporaryDirectory(prefix="c360-dbt-") as directory:
        temp = Path(directory)
        (temp / "profiles.yml").write_text(OFFLINE_PROFILE, encoding="utf-8")
        target = temp / "target"
        args = [
            str(dbt), "--log-path", str(temp / "logs"),
            "parse", "--project-dir", str(project),
            "--profiles-dir", str(temp), "--target", "offline",
            "--target-path", str(target), "--no-partial-parse",
            "--vars", json.dumps({
                "identity_knowledge_cutoff_utc": settings["identity_knowledge_cutoff_utc"]
            }),
        ]
        # No inherited connection secrets or dbt invocation overrides.
        env = {
            "PATH": "/home/airflow/dbt-venv/bin:/usr/local/bin:/usr/bin:/bin",
            "HOME": str(temp),
            "LANG": "C.UTF-8",
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        }
        subprocess.run(
            args, cwd=project, env=env, check=True, timeout=180,
            stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
        manifest = json.loads((target / "manifest.json").read_text(encoding="utf-8"))
        inventory = inspect_manifest(manifest)
    return {
        **settings,
        "status": "DBT_PARSE_VERIFIED",
        **inventory,
        "executed_data_tests": 0,
        "warehouse_statements_executed": 0,
    }


def summarize(conf, plan, parsed):
    settings = validate_config(conf)
    for result, expected in ((plan, "PLAN_VERIFIED"), (parsed, "DBT_PARSE_VERIFIED")):
        if (
            result.get("status") != expected
            or any(result.get(k) != v for k, v in settings.items())
            or result.get("warehouse_statements_executed") != 0
        ):
            raise ValueError("Missing or inconsistent dry-run evidence")
    if parsed.get("executed_data_tests") != 0:
        raise ValueError("Unexpected runtime test execution")
    return {
        **settings,
        "status": "LOCAL_DRY_RUN_VERIFIED",
        "batches": plan["batches"],
        "accepted_records": plan["accepted_records"],
        "rejected_records": plan["rejected_records"],
        "plan_sha256": plan["plan_sha256"],
        "sources": parsed["sources"],
        "models": parsed["models"],
        "registered_data_tests": parsed["registered_data_tests"],
        "executed_data_tests": 0,
        "warehouse_statements_executed": 0,
        "checkpoint_advanced": False,
        "publication_performed": False,
    }
