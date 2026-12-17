"""Exercise the rendered candidate SQL offline with synthetic normalized evidence."""
import datetime as dt
import sqlite3
import unittest
from pathlib import Path

from jinja2 import Environment, StrictUndefined


DBT = Path(__file__).resolve().parents[2] / "dbt_project"
CUTOFF = "2026-01-05T00:00:00.000000Z"


def render(path, cutoff=CUTOFF):
    macro = (DBT / "macros/identity_knowledge_cutoff.sql").read_text(encoding="utf-8-sig")
    body = (DBT / path).read_text(encoding="utf-8-sig")
    template = Environment(undefined=StrictUndefined).from_string(macro + body)
    return template.render(
        config=lambda **kw: "",
        ref=lambda name: name,
        modules={"datetime": dt},
        run_started_at=dt.datetime(2026, 1, 5, tzinfo=dt.timezone.utc),
        var=lambda name, default: default if cutoff is None else cutoff,
    )


class TestIdentityCandidates(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.create_function("to_timestamp_ntz", 2, lambda text, fmt: text)
        self.db.execute("""
            create table int_identity_evidence (
                source_system, source_customer_id, source_occurrence_key,
                evidence_type, evidence_value, evidence_status,
                observed_at, ingested_at, batch_id, contract_version,
                is_synthetic, source_locator
            )
        """)

    def add(self, source, person, key, token, day=2, arrived=3, kind="loyalty_id", status=None):
        state = status or ("MISSING" if token is None else "VALID")
        self.db.execute(
            "insert into int_identity_evidence values (?,?,?,?,?,?,?,?,?,?,?,?)",
            (source, person, key, kind, token, state,
             f"2026-01-{day:02d} 00:00:00.000000", f"2026-01-{arrived:02d} 00:00:00.000000",
             "batch", "1.0", source != "web", "loc-" + key),
        )

    def failures(self, check, cutoff=CUTOFF):
        sql = render(f"tests/assert_identity_candidate_{check}.sql", cutoff)
        return sum(n for _, n in self.db.execute(sql))

    def evaluate(self, cutoff=CUTOFF, validate=True):
        sql = render("models/integration/int_identity_candidates.sql", cutoff)
        self.db.execute("drop table if exists int_identity_candidates")
        self.db.execute("create table int_identity_candidates as " + sql)
        if validate:
            self.assertEqual(self.failures("coverage", cutoff), 0)
            self.assertEqual(self.failures("rules", cutoff), 0)
        rows = self.db.execute("""
            select source_occurrence_key, candidate_status, candidate_count,
                   candidate_crm_customer_id, candidate_crm_occurrence_key
            from int_identity_candidates
        """).fetchall()
        self.assertEqual(len(rows), len({r[0] for r in rows}))
        return {key: (state, count, owner, version) for key, state, count, owner, version in rows}

    def test_all_channels_and_namespace_isolation(self):
        for source, kind, token in (
            ("web", "web_user_id", "42"), ("pos", "loyalty_id", "42"),
            ("mobile", "email", "x@example.invalid"),
        ):
            self.add("crm", "c-" + source, "v-" + source, token, day=1, kind=kind)
            self.add(source, "42", source, token, kind=kind)
        rows = self.evaluate()
        for source in ("web", "pos", "mobile"):
            self.assertEqual(rows[source], ("UNIQUE_CANDIDATE", 1, "c-" + source, "v-" + source))

    def test_missing_invalid_and_unknown(self):
        self.add("crm", "c", "v", None, day=1)
        self.add("pos", "p", "missing", None)
        self.add("pos", "p", "unknown", "other")
        self.add("pos", "p", "invalid", None, status="INVALID")
        rows = self.evaluate()
        self.assertEqual(rows["missing"], ("MISSING_EVIDENCE", 0, None, None))
        self.assertEqual(rows["unknown"], ("NO_CANDIDATE", 0, None, None))
        self.assertEqual(rows["invalid"], ("INVALID_EVIDENCE", 0, None, None))

    def test_half_open_change_and_cleared_token(self):
        self.add("crm", "c", "v1", "A", day=1)
        self.add("crm", "c", "v2", "B", day=3)
        self.add("crm", "c", "v3", None, day=4, arrived=4)
        for day, token in [(2,"A"), (3,"A"), (3,"B"), (4,"B")]:
            self.add("pos", "p", f"{day}{token}", token, day=day, arrived=4)
        rows = self.evaluate()
        self.assertEqual([rows[k][3] for k in ("2A","3A","3B","4B")], ["v1", None, "v2", None])

    def test_late_correction_respects_knowledge_cutoff(self):
        self.add("crm", "c", "v1", "A", day=1)
        self.add("crm", "c", "v2", "B", day=2, arrived=5)
        self.add("pos", "p", "x", "A", day=3)
        early = "2026-01-04T23:59:59.999999Z"
        self.assertEqual(self.evaluate(early)["x"][3], "v1")
        self.assertEqual(self.evaluate()["x"][0], "NO_CANDIDATE")
        self.assertEqual(self.evaluate(early)["x"][3], "v1")

    def test_future_versions_and_invisible_activities(self):
        self.add("crm", "c", "v", "A", day=4, arrived=4)
        self.add("pos", "p", "before", "A")
        self.add("pos", "p", "late", "A", arrived=6)
        self.add("pos", "p", "future", "A", day=6)
        self.assertEqual(self.evaluate(), {"before": ("NO_CANDIDATE", 0, None, None)})

    def test_shared_token_never_selects_a_winner(self):
        self.add("crm", "c1", "v1", "A", day=1)
        self.add("crm", "c2", "v2", "A", day=1)
        self.add("pos", "p", "x", "A")
        self.assertEqual(self.evaluate()["x"], ("MULTIPLE_CANDIDATES", 2, None, None))

    def test_repeat_observations_and_replay(self):
        self.add("crm", "c", "v1", "A", day=1)
        self.add("crm", "c", "v2", "A", day=2)
        for key in ("x", "y"):
            self.add("pos", "p", key, "A")
        rows = self.evaluate(None)
        self.assertEqual(rows, self.evaluate())
        self.assertEqual(rows, {k: ("UNIQUE_CANDIDATE", 1, "c", "v2") for k in ("x", "y")})

    def test_duplicate_effective_time_blocks_validation(self):
        self.add("crm", "c", "v1", "A")
        self.add("crm", "c", "v2", "B")
        self.add("pos", "p", "x", "A")
        self.assertIsNone(self.evaluate(validate=False)["x"][2])
        self.assertGreater(self.failures("rules"), 0)

    def test_reconciliation_detects_tampering(self):
        self.add("crm", "c", "v", "A")
        self.add("pos", "p", "x", "A")
        self.add("pos", "p", "y", "A")
        self.evaluate()
        self.db.execute("update int_identity_candidates set candidate_crm_customer_id='wrong'")
        self.assertEqual(self.failures("rules"), 2)
        self.db.execute("delete from int_identity_candidates where source_occurrence_key='x'")
        self.db.execute("insert into int_identity_candidates select * from int_identity_candidates")
        self.assertEqual(self.failures("coverage"), 2)

    def test_malformed_cutoff_is_rejected(self):
        with self.assertRaises(ValueError):
            self.evaluate("2026-01-05 00:00:00")
