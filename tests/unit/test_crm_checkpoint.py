import contextlib
import importlib
import io
import json
import sys
import types
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

from src.ingestion.crm_checkpoint import (
    commit_checkpoint,
    load_checkpoint
)
from src.ingestion.crm_publisher import (
    capture_crm_snapshot,
    publish_crm_snapshot
)
from src.utils.lineage import crm_batch_id


class TestCRMCheckpoint(unittest.TestCase):

    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

        self.root = Path(self.directory.name)
        self.cutoff = datetime(
            2019, 9, 1, tzinfo=timezone.utc
        )

        self.row = {
            "crm_customer_id": "CRM0000001",
            "web_user_id": 33869381,
            "customer_name": "Synthetic Customer",
            "email": "customer1@example.invalid",
            "city": "Nagpur",
            "loyalty_id": "LOY0000001",
            "loyalty_tier": "Gold",
            "created_at": self.cutoff,
            "updated_at": self.cutoff
        }

        self.baseline = self.publish(
            self.row, self.cutoff
        )

        self.checkpoint = commit_checkpoint(
            self.baseline["batch_id"], self.root
        )

        self.path = self.root / "checkpoints" / "crm.json"
        self.original = self.path.read_bytes()

        self.watermark = (
            self.cutoff, "CRM0000001"
        )

    def publish(self, row, cutoff, watermark=None):
        metadata = capture_crm_snapshot(
            lambda: iter([row]),
            cutoff,
            watermark,
            root=self.root
        )

        return publish_crm_snapshot(
            metadata,
            cutoff,
            watermark,
            root=self.root
        )

    def updated_row(self):
        row = self.row.copy()
        row["loyalty_tier"] = "Silver"
        row["updated_at"] += timedelta(days=2)
        return row

    def test_checkpoint_replay(self):
        result = commit_checkpoint(
            self.baseline["batch_id"], self.root
        )

        self.assertEqual(result, load_checkpoint(self.root))
        self.assertEqual(self.original, self.path.read_bytes())

    def test_corrupted_raw_object(self):
        row = self.updated_row()

        manifest = self.publish(
            row, row["updated_at"], self.watermark
        )

        raw = self.root / manifest["objects"]["raw"]["object_key"]
        raw.write_bytes(b"corrupted")

        with self.assertRaises(RuntimeError):
            commit_checkpoint(
                manifest["batch_id"], self.root
            )

        self.assertEqual(self.original, self.path.read_bytes())

    def test_rejected_records(self):
        row = self.updated_row()
        row["customer_name"] = ""

        manifest = self.publish(
            row, row["updated_at"], self.watermark
        )

        with self.assertRaises(RuntimeError):
            commit_checkpoint(
                manifest["batch_id"], self.root
            )

        self.assertEqual(self.original, self.path.read_bytes())

    def test_previous_watermark_mismatch(self):
        row = self.updated_row()

        manifest = self.publish(
            row,
            row["updated_at"],
            (self.cutoff, "CRM0000002")
        )

        with self.assertRaises(RuntimeError):
            commit_checkpoint(
                manifest["batch_id"], self.root
            )

        self.assertEqual(self.original, self.path.read_bytes())

    def test_missing_manifest(self):
        with self.assertRaises(FileNotFoundError):
            commit_checkpoint("a" * 64, self.root)

        self.assertEqual(self.original, self.path.read_bytes())


class _FakeTransaction:

    def __init__(self):
        self.rolled_back = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc_type is not None:
            self.rolled_back = True
        return False


class _FakeCursor:

    def __init__(self, responses, queries):
        self._responses = list(responses)
        self._queries = queries

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def execute(self, query, params=None):
        self._queries.append((query, list(params) if params is not None else None))
        return None

    def fetchall(self):
        item = self._responses.pop(0)
        if isinstance(item, Exception):
            raise item
        return item


class _FakeConnection:

    def __init__(self, responses):
        self.responses = responses
        self.queries = []
        self.tx = _FakeTransaction()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        return False

    def transaction(self):
        return self.tx

    def execute(self, query, params=None):
        return None

    def cursor(self, row_factory=None):
        return _FakeCursor(self.responses, self.queries)


@contextlib.contextmanager
def _crm_modules():
    try:
        import psycopg  # noqa: F401
        import psycopg.rows  # noqa: F401
    except ModuleNotFoundError:
        psycopg_mod = types.ModuleType("psycopg")
        psycopg_mod.connect = None
        rows_mod = types.ModuleType("psycopg.rows")
        rows_mod.dict_row = object()
        psycopg_mod.rows = rows_mod
        with patch.dict(
            sys.modules,
            {"psycopg": psycopg_mod, "psycopg.rows": rows_mod},
        ):
            sys.modules.pop("src.ingestion.crm_pipeline", None)
            sys.modules.pop("src.ingestion.crm_reader", None)
            try:
                yield (
                    importlib.import_module("src.ingestion.crm_reader"),
                    importlib.import_module("src.ingestion.crm_pipeline"),
                )
            finally:
                sys.modules.pop("src.ingestion.crm_pipeline", None)
                sys.modules.pop("src.ingestion.crm_reader", None)
    else:
        yield (
            importlib.import_module("src.ingestion.crm_reader"),
            importlib.import_module("src.ingestion.crm_pipeline"),
        )


class TestCRMPipelineAndReaderFailures(unittest.TestCase):

    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.t0 = datetime(2019, 9, 1, tzinfo=timezone.utc)
        self.t1 = datetime(2019, 9, 3, tzinfo=timezone.utc)
        self.row = {
            "crm_customer_id": "CRM0000001",
            "web_user_id": 33869381,
            "customer_name": "Synthetic Customer",
            "email": "customer1@example.invalid",
            "city": "Nagpur",
            "loyalty_id": "LOY0000001",
            "loyalty_tier": "Gold",
            "created_at": self.t0,
            "updated_at": self.t0,
        }

    def _run_cli(self, crm_pipeline, responses, cutoff, previous_watermark=None):
        argv = [
            "crm_pipeline",
            "--staging-dir", str(self.root),
            "--cutoff", cutoff.isoformat(),
        ]
        if previous_watermark is not None:
            argv.extend([
                "--previous-watermark",
                previous_watermark[0].isoformat(),
                previous_watermark[1],
            ])
        stdout = io.StringIO()
        conn = _FakeConnection(responses)
        with patch.object(sys, "argv", argv), \
                patch.object(crm_pipeline.getpass, "getpass", return_value="x"), \
                patch.object(crm_pipeline.psycopg, "connect", return_value=conn), \
                contextlib.redirect_stdout(stdout):
            crm_pipeline.main()
        return stdout.getvalue()

    def test_crm_reader_mid_stream_io_failure_raises(self):
        conn = _FakeConnection([
            [self.row],
            OSError("Simulated DB read failure"),
        ])
        with _crm_modules() as (crm_reader, _):
            gen = crm_reader.read_crm_batches(conn, self.t0, batch_size=1)
            first = next(gen)
            self.assertEqual(len(first), 1)
            with self.assertRaisesRegex(OSError, "Simulated DB read failure"):
                next(gen)
        self.assertTrue(conn.tx.rolled_back)

    def test_corrupted_row_blocks_success_and_checkpoint_advancement(self):
        with _crm_modules() as (_, crm_pipeline):
            self._run_cli(crm_pipeline, [[self.row], []], self.t0)
            base_id = crm_batch_id(None, self.t0, "1.0")
            commit_checkpoint(base_id, self.root)
            checkpoint_path = self.root / "checkpoints" / "crm.json"
            baseline_checkpoint = checkpoint_path.read_bytes()
            baseline_manifest = (
                self.root / "manifests" / "crm" / f"{base_id}.json"
            ).read_bytes()

            bad_row = self.row.copy()
            bad_row["crm_customer_id"] = "CRM0000002"
            bad_row["customer_name"] = ""
            bad_row["updated_at"] = self.t1

            stdout = io.StringIO()
            conn = _FakeConnection([[bad_row], []])
            argv = [
                "crm_pipeline",
                "--staging-dir", str(self.root),
                "--cutoff", self.t1.isoformat(),
                "--previous-watermark", self.t0.isoformat(), "CRM0000001",
            ]
            with patch.object(sys, "argv", argv), \
                    patch.object(crm_pipeline.getpass, "getpass", return_value="x"), \
                    patch.object(crm_pipeline.psycopg, "connect", return_value=conn), \
                    contextlib.redirect_stdout(stdout):
                with self.assertRaisesRegex(RuntimeError, "CRM reconciliation failed"):
                    crm_pipeline.main()

            self.assertNotIn("CRM SNAPSHOT RECONCILIATION: PASSED", stdout.getvalue())
            failed_id = crm_batch_id((self.t0, "CRM0000001"), self.t1, "1.0")
            failed_manifest = json.loads(
                (self.root / "manifests" / "crm" / f"{failed_id}.json")
                .read_text(encoding="utf-8")
            )
            self.assertEqual(failed_manifest["input_count"], 1)
            self.assertEqual(failed_manifest["accepted_count"], 0)
            self.assertEqual(failed_manifest["rejected_count"], 1)

            with self.assertRaisesRegex(RuntimeError, "CRM checkpoint quality gate failed"):
                commit_checkpoint(failed_id, self.root)
            self.assertEqual(baseline_checkpoint, checkpoint_path.read_bytes())
            self.assertEqual(
                baseline_manifest,
                (self.root / "manifests" / "crm" / f"{base_id}.json").read_bytes(),
            )

    def test_mid_stream_io_failure_writes_no_manifest_and_retry_succeeds(self):
        with _crm_modules() as (_, crm_pipeline):
            self._run_cli(crm_pipeline, [[self.row], []], self.t0)
            base_id = crm_batch_id(None, self.t0, "1.0")
            commit_checkpoint(base_id, self.root)
            checkpoint_path = self.root / "checkpoints" / "crm.json"
            baseline_checkpoint = checkpoint_path.read_bytes()

            next_row = self.row.copy()
            next_row["loyalty_tier"] = "Silver"
            next_row["updated_at"] = self.t1
            retry_id = crm_batch_id((self.t0, "CRM0000001"), self.t1, "1.0")

            with self.assertRaisesRegex(OSError, "Simulated connection reset"):
                self._run_cli(
                    crm_pipeline,
                    [[self.row], OSError("Simulated connection reset")],
                    self.t1,
                    (self.t0, "CRM0000001"),
                )

            self.assertFalse(
                (self.root / "manifests" / "crm" / f"{retry_id}.json").exists()
            )
            self.assertFalse(
                (self.root / "source_archive" / "crm" / retry_id / "receipt.json").exists()
            )
            self.assertEqual(baseline_checkpoint, checkpoint_path.read_bytes())

            output = self._run_cli(
                crm_pipeline,
                [[next_row], []],
                self.t1,
                (self.t0, "CRM0000001"),
            )
            self.assertIn("CRM SNAPSHOT RECONCILIATION: PASSED", output)
            committed = commit_checkpoint(retry_id, self.root)
            self.assertEqual(committed["batch_id"], retry_id)
            self.assertNotEqual(baseline_checkpoint, checkpoint_path.read_bytes())

    def test_crm_reader_24h_lookback_and_keyset_pagination(self):
        previous_time = datetime(2019, 9, 2, 12, 30, 0, tzinfo=timezone.utc)
        previous_watermark = (previous_time, "CRM0000005")
        cutoff = datetime(2019, 9, 3, 12, 30, 0, tzinfo=timezone.utc)
        expected_lower_bound = datetime(2019, 9, 1, 12, 30, 0, tzinfo=timezone.utc)

        row_at_lower = {
            **self.row,
            "crm_customer_id": "CRM0000006",
            "updated_at": expected_lower_bound,
        }
        row_at_cutoff = {
            **self.row,
            "crm_customer_id": "CRM0000007",
            "updated_at": cutoff,
        }
        conn = _FakeConnection([[row_at_lower], [row_at_cutoff], []])

        with _crm_modules() as (crm_reader, _):
            batches = list(
                crm_reader.read_crm_batches(
                    conn,
                    cutoff,
                    previous_watermark=previous_watermark,
                    batch_size=1,
                )
            )

        self.assertEqual(batches, [[row_at_lower], [row_at_cutoff]])
        self.assertEqual(len(conn.queries), 3)

        first_sql, first_params = conn.queries[0]
        self.assertIn("WHERE updated_at <= %s", first_sql)
        self.assertIn("AND updated_at >= %s", first_sql)
        self.assertIn("ORDER BY updated_at, crm_customer_id", first_sql)
        self.assertNotIn("(updated_at, crm_customer_id)", first_sql)
        self.assertEqual(first_params, [cutoff, expected_lower_bound, 1])

        second_sql, second_params = conn.queries[1]
        self.assertIn("(updated_at, crm_customer_id)", second_sql)
        self.assertEqual(
            second_params,
            [cutoff, expected_lower_bound, expected_lower_bound, "CRM0000006", 1],
        )

        _, third_params = conn.queries[2]
        self.assertEqual(
            third_params,
            [cutoff, expected_lower_bound, cutoff, "CRM0000007", 1],
        )
