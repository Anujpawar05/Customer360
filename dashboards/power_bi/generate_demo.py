"""Build a labelled synthetic BI fixture using the actual rendered mart SQL.

Never reads source datasets or connects to the warehouse. The fixture seed,
timestamp and SQLite compatibility functions are intentionally fixed.
"""
import argparse
import csv
import datetime as dt
import hashlib
import json
from pathlib import Path
import random
import sqlite3

from jinja2 import Environment, StrictUndefined

ROOT = Path(__file__).resolve().parents[2]
DBT = ROOT / "dbt_project"
CUTOFF = "2026-12-17T00:00:00"
UNKNOWN = hashlib.sha256(b"unknown:customer").hexdigest()
SCOPE = "SYNTHETIC_SQLITE_DEMO_NOT_WAREHOUSE"
MODELS = ("mart_customer_360", "mart_customer_segments", "mart_customer_features")
QUALITY = (
    "assert_customer_360_input_cutoffs", "assert_customer_360_coverage",
    "assert_customer_360_reconciliation", "assert_customer_segment_inputs",
    "assert_customer_segment_coverage", "assert_customer_segment_reconciliation",
    "assert_customer_feature_inputs", "assert_customer_feature_coverage",
    "assert_customer_feature_reconciliation", "assert_mart_cohort_consistency",
)


def sha256(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def dateadd(unit, days, value):
    if unit != "day":
        raise ValueError("Fixture only supports days")
    return (dt.datetime.fromisoformat(value) + dt.timedelta(days=days)).isoformat()


def datediff(unit, start, end):
    if unit != "day":
        raise ValueError("Fixture only supports days")
    if start is None or end is None:
        return None
    return (dt.date.fromisoformat(end[:10]) - dt.date.fromisoformat(start[:10])).days


def render(relative):
    return Environment(undefined=StrictUndefined).from_string(
        (DBT / (relative + ".sql")).read_text(encoding="utf-8-sig")
    ).render(config=lambda **kwargs: "", ref=lambda name: name, execute=False,
             identity_knowledge_cutoff=lambda: "'" + CUTOFF + "'")


def populate(db):
    rng = random.Random(360)
    db.executescript("""
        create table dim_customer(customer_id, knowledge_cutoff, is_unknown,
            valid_from, valid_to, anchor_source, anchor_is_synthetic,
            city, loyalty_tier, profile_source, is_synthetic_profile);
        create table fact_events(event_key, customer_id, knowledge_cutoff,
            source_system, event_type, event_time, ingested_at,
            source_customer_id, source_session_id);
        create table fact_sessions(customer_id, knowledge_cutoff, source_system,
            session_start, session_end, latest_ingested_at);
        create table fact_transactions(customer_id, knowledge_cutoff, transaction_id,
            quantity, line_amount, transaction_time, ingested_at);
    """)
    db.execute("insert into dim_customer values (?,?,?,?,?,?,?,?,?,?,?)",
               (UNKNOWN, CUTOFF, 1, None, None, "unknown", None, None, None, None, None))

    def when(days):
        return dateadd("day", -days, CUTOFF)

    def digital(key, source, kinds, day, session_no):
        session = f"{key}:{source}:{session_no}"
        event_time = when(day)
        for i, kind in enumerate(kinds):
            db.execute("insert into fact_events values (?,?,?,?,?,?,?,?,?)", (
                sha256(f"{session}:{i}"), key, CUTOFF, source, kind,
                event_time, CUTOFF, key, session,
            ))
        db.execute("insert into fact_sessions values (?,?,?,?,?,?)",
                   (key, CUTOFF, source, event_time, event_time, CUTOFF))

    def pos(key, count, day):
        for index in range(count):
            for _ in range(1 + rng.randrange(3)):
                units = 1 + rng.randrange(4)
                # Quarter units are exactly representable in SQLite binary floats.
                amount = units * rng.randrange(20, 2000) / 4
                db.execute("insert into fact_transactions values (?,?,?,?,?,?,?)",
                           (key, CUTOFF, f"{key}:tx:{index}", units, amount,
                            when(day), CUTOFF))

    cities = ("Nagpur", "Pune", "Mumbai", "Delhi", "Bengaluru")
    tiers = ("Bronze", "Silver", "Gold")
    for i in range(600):
        key = sha256(f"synthetic-bi:customer:{i}")
        historical = i >= 560
        db.execute("insert into dim_customer values (?,?,?,?,?,?,?,?,?,?,?)", (
            key, CUTOFF, 0, when(365), CUTOFF if historical else None, "crm", 1,
            rng.choice(cities), rng.choice(tiers), "crm", 1,
        ))
        day = rng.choice((1, 3, 7, 12, 30, 45, 90))
        group = i % 7
        if historical:
            digital(key, "web", ["view", "cart"], day, 0)
        elif group in (1, 2, 3, 6):
            channel = rng.choice(("web", "mobile"))
            kinds = ["view"] * (1 + rng.randrange(5))
            if group in (2, 3, 6):
                kinds.append("cart")
            if group in (3, 6):
                kinds.append("purchase")
            digital(key, channel, kinds, day, 0)
            if group == 6:
                digital(key, "mobile" if channel == "web" else "web", ["view"], 2, 1)
                pos(key, 1 + rng.randrange(3), day)
        elif group in (4, 5):
            pos(key, 1 if group == 4 else 2 + rng.randrange(4), day)
    digital(UNKNOWN, "web", ["view"], 2, 0)


def build():
    db = sqlite3.connect(":memory:")
    db.row_factory = sqlite3.Row
    db.create_function("sha2", 2, lambda s, _: sha256(s))
    db.create_function("dateadd", 3, dateadd)
    db.create_function("datediff", 3, datediff)
    db.create_function("to_char", 2, lambda s, _: dt.datetime.fromisoformat(s).strftime("%Y%m%d%H%M%S%f"))
    try:
        populate(db)
        for model in MODELS:
            db.execute(f"create table {model} as " + render("models/marts/" + model))
        for test in QUALITY:
            if db.execute(render("tests/" + test)).fetchone() is not None:
                raise ValueError(f"Synthetic mart quality gate failed: {test}")
        data = {model: [dict(row) for row in db.execute(
            f"select * from {model} order by customer_id"
        )] for model in MODELS}
        seg = {r["customer_id"]: r for r in data[MODELS[1]]}
        feat = {r["customer_id"]: r for r in data[MODELS[2]]}
        if len(seg) != len(data[MODELS[1]]) or len(feat) != len(data[MODELS[2]]):
            raise ValueError("Duplicate cohort key")
        # The BI-only flat projection retains unique known customers, avoiding
        # ambiguous one-to-one relationships. Historical feature values stay null.
        feature_fields = [key for key in data[MODELS[2]][0]
                          if key not in ("customer_id", "knowledge_cutoff")]
        report = []
        for row in data[MODELS[0]]:
            if row["is_unknown"]:
                continue
            key = row["customer_id"]
            segment = seg[key]
            report.append({
                "demo_scope": SCOPE, **row,
                "primary_segment": segment["primary_segment"],
                "active_channel_count": segment["active_channel_count"],
                "activity_recency_days": segment["activity_recency_days"],
                "pos_recency_days": segment["pos_recency_days"],
                "observation_reference_at": segment["observation_reference_at"],
                **{f"feature_{field}": feat.get(key, {}).get(field) for field in feature_fields},
            })
        data["demo_customer"] = report
        return data
    finally:
        db.close()


def summarize(data):
    rows = data["demo_customer"]
    segments = {}
    for r in rows:
        value = r["primary_segment"]
        segments[value] = segments.get(value, 0) + 1
    return {
        "scope": SCOPE,
        "fixture_cutoff_utc": CUTOFF + "Z",
        "row_counts": {name: len(items) for name, items in data.items()},
        "quality_checks_passed": list(QUALITY),
        "report_metrics": {
            "known_customers": len(rows),
            "current_customers": sum(r["customer_status"] == "CURRENT" for r in rows),
            "historical_activity_customers": sum(r["customer_status"] == "HISTORICAL_ACTIVITY" for r in rows),
            "active_customers": sum(r["active_channel_count"] > 0 for r in rows),
            "web_events": sum(r["web_event_count"] for r in rows),
            "mobile_events": sum(r["mobile_event_count"] for r in rows),
            "synthetic_pos_amount": f'{sum(r["synthetic_pos_amount"] for r in rows):.2f}',
            "customer_attributed_pos_transactions": sum(r["pos_transaction_count"] for r in rows),
            "feature_eligible_customers": sum(r["feature_feature_key"] is not None for r in rows),
            "web_events_7d": sum(r["feature_web_event_7d"] or 0 for r in rows),
            "mobile_events_7d": sum(r["feature_mobile_event_7d"] or 0 for r in rows),
            "segment_counts": dict(sorted(segments.items())),
        },
    }


def export(output):
    output = Path(output).resolve()
    if output.is_relative_to(ROOT.resolve()):
        raise ValueError("Output directory must be outside the repository")
    if output.exists():
        raise FileExistsError("Choose a new output directory; existing files are not overwritten")
    data = build()
    manifest = summarize(data)
    output.mkdir(parents=True, exist_ok=False)
    files = {}
    for name, records in data.items():
        target = output / f"{name}.csv"
        with target.open("x", encoding="utf-8", newline="") as handle:
            writer = csv.DictWriter(handle, fieldnames=list(records[0]), lineterminator="\n")
            writer.writeheader()
            writer.writerows(records)
        files[target.name] = hashlib.sha256(target.read_bytes()).hexdigest()
    manifest["csv_sha256"] = files
    (output / "demo_manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")
    return manifest


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args()
    print(json.dumps(export(args.output), indent=2))


if __name__ == "__main__":
    main()
