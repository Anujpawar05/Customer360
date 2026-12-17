"""Run the rendered bridge delta locally. Emulate only the keyed MERGE write."""
import hashlib
import sqlite3
import unittest
from pathlib import Path

from jinja2 import Environment, StrictUndefined


DBT = Path(__file__).resolve().parents[2] / "dbt_project"
BRIDGE = "bridge_customer_identity"


def digest(value):
    return hashlib.sha256(value.encode()).hexdigest()


class TestIdentityBridge(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        self.db.row_factory = sqlite3.Row
        self.db.create_function("sha2", 2, lambda value, bits: digest(value) if bits == 256 else None)
        self.db.create_function("to_char", 2, lambda instant, fmt: str(instant).zfill(20))
        self.db.execute("""
            create table int_identity_evidence (
                source_system, source_customer_id, source_occurrence_key,
                observed_at, ingested_at, evidence_type, evidence_value,
                evidence_status, batch_id, contract_version, is_synthetic, source_locator
            )
        """)
        self.incremental = False
        self.count = 0

    def add(self, channel, identity, day, token, arrived=None, kind=None, key=None):
        self.count += 1
        field = kind or {"pos": "loyalty_id", "mobile": "email", "web": "web_user_id"}[channel]
        self.db.execute(
            "insert into int_identity_evidence values (?,?,?,?,?,?,?,?,?,?,?,?)",
            (channel, identity, key or str(self.count), day, arrived or day, field, token,
             "VALID" if token else "MISSING", "batch", "1.0", channel != "web", "loc"),
        )

    def crm(self, identity="C", day=1, loyalty="L", web=None, email=None, arrived=None):
        for kind, token in (("web_user_id", web), ("loyalty_id", loyalty), ("email", email)):
            self.add("crm", identity, day, token, arrived, kind, f"{identity}-{day}")

    def sql(self, path):
        raw = (DBT / (path + ".sql")).read_text(encoding="utf-8-sig")
        return Environment(undefined=StrictUndefined).from_string(raw).render(
            ref=lambda name: name, config=lambda **kwargs: "", this=BRIDGE,
            is_incremental=lambda: self.incremental,
            identity_knowledge_cutoff=lambda: str(self.cutoff), var=lambda *args: self.cutoff,
        )

    def errors(self, name):
        return self.db.execute(self.sql("tests/assert_identity_bridge_" + name)).fetchall()

    def build(self, cutoff=10, blocked=False):
        self.cutoff = cutoff
        for name in ("candidates", "conflicts", "decisions", "periods", "assignments"):
            table = "int_identity_" + name
            self.db.execute(f"drop table if exists {table}")
            self.db.execute(f"create table {table} as " + self.sql("models/integration/" + table))
        self.db.execute("drop table if exists delta")
        self.db.execute("create table delta as " + self.sql("models/integration/" + BRIDGE))
        changes = self.db.execute("select * from delta").fetchall()
        self.assertEqual(len(changes), len({r["identity_version_key"] for r in changes}))
        if blocked:
            self.assertFalse(changes)
            self.assertTrue(self.errors("reconciliation"))
            return
        if not self.incremental:
            self.db.execute(f"create table {BRIDGE} as select * from delta")
            self.db.execute(f"create unique index version_key on {BRIDGE}(identity_version_key)")
            self.incremental = True
        else:
            self.db.execute(f"""
                insert into {BRIDGE} select * from delta where true
                on conflict(identity_version_key) do update set known_to = excluded.known_to
            """)
        for check in ("intervals", "coverage", "anchors", "reconciliation"):
            self.assertFalse(self.errors(check), check)
        return len(changes)

    def at(self, channel, identity, day, known=None):
        when = self.cutoff if known is None else known
        rows = self.db.execute(f"""
            select * from {BRIDGE} where source_system = ? and source_customer_id = ?
            and valid_from <= ? and (valid_to is null or ? < valid_to)
            and known_from <= ? and (known_to is null or ? < known_to)
        """, (channel, identity, day, day, when, when)).fetchall()
        self.assertLessEqual(len(rows), 1)
        return dict(rows[0]) if rows else None

    def test_empty_then_crm_only(self):
        self.assertEqual(self.build(3), 0)
        self.crm(arrived=4, web="42")
        self.assertEqual(self.build(4), 1)
        self.assertIsNone(self.at("crm", "C", 1, 3))
        self.assertEqual(self.at("crm", "C", 1)["customer_id"], digest("customer:v1:crm:C"))

    def test_anchors_start_at_observation(self):
        self.crm(web="42", email="a@example.invalid")
        self.add("pos", "p", 2, "L")
        self.add("mobile", "m", 3, "a@example.invalid")
        self.add("web", "42", 4, "42")
        self.build()
        for pair in [("crm", "C"), ("mobile", "m"), ("pos", "p")]:
            self.assertEqual(self.at(*pair, 3)["customer_id"], digest("customer:v1:crm:C"))
            self.assertEqual(self.at(*pair, 4)["customer_id"], digest("customer:v1:web:42"))
        self.assertIsNone(self.at("web", "42", 3))

    def test_namespaces_and_missing_evidence(self):
        for channel in ["mobile", "pos"]:
            self.add(channel, "a:b", 2, None)
        self.add("pos", "b", 2, None)
        self.build()
        rows = self.db.execute(f"select distinct customer_id from {BRIDGE}").fetchall()
        self.assertEqual(len(rows), 3)
        self.assertNotIn("evidence_value", self.at("pos", "b", 2))

    def test_no_version_churn_on_replay(self):
        self.crm()
        self.add("pos", "p", 2, "L")
        self.assertEqual(self.build(3), 2)
        original = self.at("pos", "p", 2)
        self.assertEqual(self.build(3), 0)
        self.crm(day=4)
        self.add("pos", "p", 5, "L")
        self.assertEqual(self.build(6), 0)
        self.assertEqual(original, self.at("pos", "p", 5))

    def test_late_knowledge_changes_only_affected_history(self):
        self.add("pos", "p", 2, "L")
        self.add("pos", "other", 2, None)
        self.crm(arrived=7)
        self.build(5)
        self.assertEqual(self.build(7), 3)
        self.assertEqual(self.at("pos", "p", 2, 6)["match_status"], "STANDALONE")
        self.assertEqual(self.at("pos", "p", 2, 7)["owner_crm_id"], "C")
        self.assertEqual(self.at("pos", "other", 2)["known_from"], 5)
        self.assertEqual(self.build(7), 0)

    def test_inactive_claimant_and_late_conflict(self):
        self.crm()
        self.add("pos", "a", 2, "L")
        self.add("pos", "b", 4, "L", arrived=8)
        self.build(6)
        self.build(8)
        self.assertEqual(self.at("pos", "a", 4, 7)["match_status"], "MATCHED")
        self.assertEqual(self.at("pos", "a", 3)["match_status"], "MATCHED")
        a, b = (self.at("pos", who, 4) for who in ("a", "b"))
        self.assertEqual(a["match_status"], "CONFLICT")
        self.assertNotEqual(a["customer_id"], b["customer_id"])
        self.assertIsNone(a["owner_crm_id"])

    def test_web_anchor_retirement_splits_all_members(self):
        self.crm(web="42")
        self.add("web", "42", 2, "42")
        self.add("pos", "p", 3, "L")
        self.crm(day=5, web="7")
        self.add("web", "7", 7, "7")
        self.build()
        self.assertEqual(self.at("web", "42", 5)["match_rule"], "TOKEN_RETIRED")
        for instant, anchor in [(4, "web:42"), (5, "crm:C"), (7, "web:7")]:
            self.assertEqual(self.at("pos", "p", instant)["customer_id"], digest("customer:v1:" + anchor))

    def test_new_competing_crm_claim_suspends_inactive_match(self):
        self.crm()
        self.add("pos", "p", 3, "L")
        self.crm("B", day=4)
        self.build()
        self.assertEqual(self.at("pos", "p", 4)["match_rule"], "CRM_TOKEN_DISPUTE")

    def test_simultaneous_disagreement_abstains(self):
        self.crm()
        self.add("pos", "p", 3, "L")
        self.add("pos", "p", 3, None)
        self.add("pos", "p", 4, "L")
        self.build()
        self.assertEqual(self.at("pos", "p", 3)["match_rule"], "MIXED_INSTANT")
        self.assertIsNone(self.at("pos", "p", 4)["owner_crm_id"])

    def test_same_cutoff_drift_and_backward_write_blocked(self):
        self.crm()
        self.build(5)
        self.add("pos", "p", 3, "L")
        self.build(5, blocked=True)
        self.build(4, blocked=True)
        self.assertIsNone(self.at("pos", "p", 3, 5))
        self.build(6)

    def test_no_release_of_disputed_identity(self):
        self.crm()
        self.add("pos", "p", 2, "L")
        self.add("pos", "q", 3, "L")
        self.build(4)
        self.db.execute("update int_identity_evidence set evidence_value='Z' where source_customer_id='q'")
        self.build(6, blocked=True)
        self.assertEqual(self.at("pos", "p", 3)["match_status"], "CONFLICT")

    def test_reassigned_owner_requires_review(self):
        self.crm()
        self.add("pos", "p", 4, "L")
        self.build(5)
        self.crm(day=3, loyalty=None, arrived=6)
        self.crm("B", day=3, arrived=6)
        self.build(6, blocked=True)
        self.assertEqual(self.at("pos", "p", 4)["owner_crm_id"], "C")

    def test_crm_only_coverage_is_mandatory(self):
        self.crm()
        self.crm("B", loyalty=None)
        self.build()
        self.db.execute(f"delete from {BRIDGE} where source_customer_id='B'")
        self.assertTrue(self.errors("coverage"))

    def test_disappearing_identity_blocks_entire_delta(self):
        self.crm()
        self.add("pos", "p", 2, "L")
        self.build(4)
        self.db.execute("delete from int_identity_evidence where source_system='pos'")
        self.add("mobile", "m", 5, None)
        self.build(6, blocked=True)
        self.assertIsNotNone(self.at("pos", "p", 5))
        self.assertIsNone(self.at("mobile", "m", 5))

    def test_history_and_anchor_checks_detect_tampering(self):
        self.crm()
        self.add("pos", "p", 2, "L")
        self.build(4)
        self.add("pos", "q", 5, "L")
        self.build(6)
        self.db.execute(f"update {BRIDGE} set known_to = 5 where known_to = 6")
        self.assertTrue(self.errors("intervals"))
        self.db.execute(f"update {BRIDGE} set customer_id='bad' where source_system = 'pos'")
        self.assertTrue(self.errors("anchors"))
        self.db.execute(f"delete from {BRIDGE} where source_customer_id='q'")
        self.assertTrue(self.errors("coverage"))
        self.assertTrue(self.errors("reconciliation"))
