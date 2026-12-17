"""Exercise cutoff-scoped candidate and decision SQL against normalized fixtures."""
import sqlite3
import unittest
from pathlib import Path

from jinja2 import Environment, StrictUndefined


DBT = Path(__file__).resolve().parents[2] / "dbt_project"


class TestIdentityDecisions(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.execute("""
            create table int_identity_evidence (
                source_system, source_customer_id, source_occurrence_key,
                observed_at, ingested_at, evidence_type, evidence_value,
                evidence_status, batch_id, contract_version, is_synthetic, source_locator
            )
        """)

    def add(self, person, key, token, day=2, source="pos", kind="loyalty_id", arrived=None, status=None):
        # Integer instants keep event order and ingestion order independent.
        state = status or ("MISSING" if token is None else "VALID")
        self.db.execute(
            "insert into int_identity_evidence values (?,?,?,?,?,?,?,?,?,?,?,?)",
            (source, person, key, day, arrived if arrived is not None else day,
             kind, token, state, "batch", "1.0", source != "web", "loc-" + key),
        )

    def crm(self, owner, token, day=1, kind="loyalty_id"):
        self.add(owner, f"{owner}-{kind}-{day}", token, day, "crm", kind)

    def render(self, path):
        sql = (DBT / path).read_text(encoding="utf-8-sig")
        return Environment(undefined=StrictUndefined).from_string(sql).render(
            ref=lambda name: name, config=lambda **kwargs: "",
            identity_knowledge_cutoff=lambda: str(self.cutoff),
        )

    def failures(self, name):
        sql = self.render(f"tests/assert_identity_{name}.sql")
        return sum(row[1] for row in self.db.execute(sql))

    def evaluate(self, cutoff=10):
        self.cutoff = cutoff
        for model in ("int_identity_candidates", "int_identity_conflicts", "int_identity_decisions"):
            self.db.execute(f"drop table if exists {model}")
            sql = self.render(f"models/integration/{model}.sql")
            self.db.execute(f"create table {model} as " + sql)
        for name in ("conflict_boundaries", "decision_coverage", "decision_safety"):
            self.assertEqual(self.failures(name), 0, name)
        rows = self.db.execute("select * from int_identity_decisions").fetchall()
        for row in rows:
            self.assertNotIn("evidence_value", row.keys())
            if row["match_status"] != "MATCHED":
                self.assertIsNone(row["matched_crm_customer_id"])
                self.assertIsNone(row["matched_crm_occurrence_key"])
        return {r["source_occurrence_key"]: dict(r) for r in rows}

    def test_exact_cross_channel_links_are_scoped(self):
        for source, kind, token in [("web", "web_user_id", "42"), ("pos", "loyalty_id", "42"),
                                    ("mobile", "email", "x@example.invalid")]:
            self.crm("C", token, kind=kind)
            self.add("42", source, token, source=source, kind=kind)
        rows = self.evaluate()
        self.assertEqual(set(rows), {"web", "pos", "mobile"})
        self.assertEqual({r["matched_crm_customer_id"] for r in rows.values()}, {"C"})

    def test_missing_and_unowned_are_distinct(self):
        self.add("a", "x", None)
        self.add("b", "y", None)
        self.add("b", "z", "unknown")
        rows = self.evaluate()
        self.assertEqual({r["match_status"] for r in rows.values()}, {"STANDALONE"})
        self.assertEqual(rows["x"]["decision_reason"], "MISSING_EVIDENCE")
        self.assertEqual(rows["z"]["decision_reason"], "NO_CANDIDATE")

    def test_repeat_and_same_owner_token_change(self):
        self.crm("C", "A")
        self.crm("C", "B", 4)
        self.add("p", "x", "A")
        self.add("p", "y", "A", 3)
        self.add("p", "z", "B", 4)
        rows = self.evaluate()
        self.assertEqual(len(rows), 3)
        self.assertEqual({r["match_status"] for r in rows.values()}, {"MATCHED"})
        self.assertEqual(rows["z"]["matched_crm_occurrence_key"], "C-loyalty_id-4")

    def test_ambiguous_owner_blocks_later_links(self):
        self.crm("A", "K")
        self.crm("B", "K")
        self.crm("B", None, 4)
        self.add("p", "x", "K")
        self.add("p", "y", "K", 4)
        rows = self.evaluate()
        self.assertEqual(rows["y"]["candidate_count"], 1)
        self.assertEqual(rows["y"]["decision_reason"], "AMBIGUOUS_CRM")
        self.assertEqual(rows["y"]["conflict_from"], 2)

    def test_same_token_reassigned_between_crm_owners(self):
        self.crm("A", "K")
        self.crm("A", None, 4)
        self.crm("B", "K", 4)
        self.add("p", "x", "K")
        self.add("p", "y", "K", 4)
        rows = self.evaluate()
        self.assertEqual(rows["x"]["matched_crm_customer_id"], "A")
        self.assertEqual(rows["y"]["decision_reason"], "CONTRADICTORY_CRM")
        self.assertEqual(rows["y"]["conflict_from"], 4)

    def test_simultaneous_contradiction_has_no_winner(self):
        self.crm("A", "K")
        self.crm("B", "L")
        self.add("p", "z", "K")
        self.add("p", "a", "L")
        rows = self.evaluate()
        self.assertEqual({r["decision_reason"] for r in rows.values()}, {"CONTRADICTORY_CRM"})

    def test_first_claimant_suspended_without_another_event(self):
        self.crm("A", "K")
        self.add("first", "x", "K", 2)
        self.add("second", "y", "K", 4)
        self.add("third", "z", "K", 6)
        rows = self.evaluate()
        self.assertEqual(rows["x"]["match_status"], "MATCHED")
        self.assertIsNone(rows["x"]["conflict_from"])
        starts = dict(self.db.execute(
            "select source_customer_id, conflict_from from int_identity_conflicts"))
        self.assertEqual(starts, {"first": 4, "second": 4, "third": 6})
        self.assertEqual(rows["y"]["decision_reason"], "SHARED_TOKEN")

    def test_late_claim_uses_knowledge_cutoff_and_replays(self):
        self.crm("A", "K")
        self.add("p", "early", "K", 2)
        self.add("p", "later", "K", 5)
        self.add("q", "late", "K", 3, arrived=7)
        before = self.evaluate(6)
        self.assertNotIn("late", before)
        self.assertEqual(before["later"]["match_status"], "MATCHED")
        after = self.evaluate(7)
        self.assertEqual(after["later"]["conflict_from"], 3)
        self.assertEqual(after["early"]["match_status"], "MATCHED")
        self.assertEqual(before, self.evaluate(6))

    def test_invalid_evidence_blocks_automatic_relink(self):
        self.crm("A", "K")
        self.add("p", "x", None, status="INVALID")
        self.add("p", "y", "K", 3)
        self.assertEqual(self.evaluate()["y"]["decision_reason"], "INVALID_EVIDENCE")

    def test_conflict_does_not_spread_to_unrelated_identity(self):
        self.crm("A", "K")
        self.crm("B", "L")
        self.add("p", "x", "K")
        self.add("q", "y", "K")
        self.add("r", "z", "L")
        rows = self.evaluate()
        self.assertEqual(rows["x"]["match_status"], "CONFLICT")
        self.assertEqual(rows["y"]["match_status"], "CONFLICT")
        self.assertEqual(rows["z"]["matched_crm_customer_id"], "B")

    def test_tied_reasons_have_deterministic_priority(self):
        self.crm("A", "K")
        self.crm("B", "K")
        self.add("p", "x", "K")
        self.add("q", "y", "K")
        rows = self.evaluate()
        self.assertEqual({r["decision_reason"] for r in rows.values()}, {"AMBIGUOUS_CRM"})
        self.db.execute("pragma reverse_unordered_selects = on")
        self.assertEqual(rows, self.evaluate())

    def test_safety_coverage_and_boundary_checks_detect_tampering(self):
        self.crm("A", "K")
        self.add("p", "x", "K")
        self.add("q", "y", "K")
        self.evaluate()
        self.db.execute("update int_identity_decisions set matched_crm_customer_id = 'wrong'")
        self.assertEqual(self.failures("decision_safety"), 2)
        self.db.execute("delete from int_identity_decisions where source_occurrence_key = 'x'")
        self.db.execute("insert into int_identity_decisions select * from int_identity_decisions")
        self.assertEqual(self.failures("decision_coverage"), 2)
        self.db.execute("delete from int_identity_conflicts")
        self.assertEqual(self.failures("conflict_boundaries"), 2)
