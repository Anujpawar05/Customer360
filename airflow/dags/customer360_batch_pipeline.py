"""Manual local validation stage; live ingestion and warehouse execution disabled."""
from datetime import datetime, timedelta, timezone

from airflow.sdk import dag, get_current_context, task


@dag(
    dag_id="customer360_batch_pipeline",
    description="Customer360 committed batch and offline dbt validation",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args={"retries": 0},
    tags=["customer360", "local-dry-run"],
)
def customer360_batch_pipeline():
    @task(multiple_outputs=False, execution_timeout=timedelta(minutes=2))
    def preflight():
        from src.orchestration.local_validation import preflight as check
        conf = get_current_context()["dag_run"].conf
        return check(conf)

    @task(multiple_outputs=False, execution_timeout=timedelta(minutes=15))
    def validate_staged_batches(settings):
        from src.orchestration.local_validation import validate_staged_batches as check
        return check(settings)

    @task(multiple_outputs=False, execution_timeout=timedelta(minutes=5))
    def parse_transformations(settings, plan):
        from src.orchestration.local_validation import parse_transformations as check
        if plan.get("status") != "PLAN_VERIFIED":
            raise ValueError("Batch plan validation required")
        return check(settings)

    @task(multiple_outputs=False, execution_timeout=timedelta(minutes=2))
    def confirm_dry_run(settings, plan, parsed):
        import json
        from src.orchestration.local_validation import summarize
        result = summarize(settings, plan, parsed)
        print(json.dumps(result, sort_keys=True))
        return result

    settings = preflight()
    plan = validate_staged_batches(settings)
    parsed = parse_transformations(settings, plan)
    confirm_dry_run(settings, plan, parsed)


customer360_batch_pipeline()
