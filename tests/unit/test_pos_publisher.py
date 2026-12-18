import contextlib
import csv
import gzip
import io
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from src.ingestion import pos_pipeline
from src.ingestion.pos_publisher import publish_pos_batch
from src.ingestion.pos_manifest import build_pos_manifest
from src.ingestion.pos_reader import read_pos_batches
from src.utils.lineage import pos_batch_id, pos_occurrence_key
from src.utils.storage import fingerprint
from src.validation.pos_contract import POS_FIELDS


class TestPOSPublisher(unittest.TestCase):

    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)

        self.root = Path(self.directory.name)
        self.checksum = "a" * 64

        self.batch = [
            {
                "source_file_sha256": self.checksum,
                "source_record_ordinal": ordinal,
                "source_occurrence_key": pos_occurrence_key(
                    self.checksum, ordinal
                ),
                "values": [
                    "TXN001", str(ordinal), "POS001", "",
                    "STORE001", "1000978", "2",
                    "125.50", "2019-10-01T10:00:00+00:00"
                ]
            }
            for ordinal in range(1, 3)
        ]

    def snapshot(self):
        return {
            p.relative_to(self.root): fingerprint(p)
            for p in self.root.rglob("*")
            if p.is_file()
        }

    def test_publication_and_replay(self):
        manifest = publish_pos_batch(self.batch, self.root)

        self.assertEqual(manifest["input_count"], 2)
        self.assertEqual(manifest["accepted_count"], 2)
        self.assertEqual(manifest["rejected_count"], 0)

        before = self.snapshot()
        self.assertEqual(len(before), 3)

        replayed = publish_pos_batch(self.batch, self.root)

        self.assertEqual(manifest, replayed)
        self.assertEqual(before, self.snapshot())

    def test_object_integrity(self):
        manifest = publish_pos_batch(self.batch, self.root)

        for metadata in manifest["objects"].values():
            path = self.root / metadata["object_key"]

            self.assertEqual(
                path.stat().st_size,
                metadata["size_bytes"]
            )

            self.assertEqual(
                fingerprint(path),
                metadata["sha256"]
            )

    def test_incomplete_publication_recovery(self):
        manifest = publish_pos_batch(self.batch, self.root)
        before = self.snapshot()

        batch_id = manifest["batch_id"]

        manifest_path = (
            self.root / "manifests" / "pos" /
            f"{batch_id}.json"
        )

        quarantine = (
            self.root /
            manifest["objects"]["quarantine"]["object_key"]
        )

        manifest_path.unlink()
        quarantine.unlink()

        recovered = publish_pos_batch(self.batch, self.root)

        self.assertEqual(manifest, recovered)
        self.assertEqual(before, self.snapshot())

    def test_corrupted_object(self):
        manifest = publish_pos_batch(self.batch, self.root)

        raw = (
            self.root /
            manifest["objects"]["raw"]["object_key"]
        )

        raw.write_bytes(b"CORRUPTED")

        before = self.snapshot()

        with self.assertRaises(RuntimeError):
            publish_pos_batch(self.batch, self.root)

        self.assertEqual(before, self.snapshot())

    def test_invalid_lineage(self):
        self.batch[0]["source_record_ordinal"] = 999

        with self.assertRaises(ValueError):
            publish_pos_batch(self.batch, self.root)

        self.assertFalse(self.snapshot())

    def test_empty_batch(self):
        with self.assertRaises(ValueError):
            publish_pos_batch([], self.root)

        self.assertFalse(self.snapshot())

    def test_mixed_batch(self):
        self.batch[0]["values"][6] = "-1"

        manifest = publish_pos_batch(self.batch, self.root)

        self.assertEqual(manifest["input_count"], 2)
        self.assertEqual(manifest["accepted_count"], 1)
        self.assertEqual(manifest["rejected_count"], 1)

        path = (
            self.root /
            manifest["objects"]["quarantine"]["object_key"]
        )

        with gzip.open(
            path, "rt", encoding="utf-8", newline=""
        ) as file:
            rows = list(csv.DictReader(file))

        self.assertEqual(len(rows), 1)
        self.assertIn("INVALID_QUANTITY", rows[0]["errors"])

    def test_manifest_count_mismatch(self):
        metadata = {
            "record_count": 0,
            "size_bytes": 100,
            "sha256": self.checksum
        }

        with self.assertRaises(ValueError):
            build_pos_manifest(
                self.checksum, 1, 2,
                metadata, metadata
            )

    def test_manifest_invalid_checksum(self):
        metadata = {
            "record_count": 1,
            "size_bytes": 100,
            "sha256": "invalid"
        }

        with self.assertRaises(ValueError):
            build_pos_manifest(
                self.checksum, 1, 2,
                metadata, metadata
            )


class _FailingTextStream:

    def __init__(self, wrapped, fail_after_lines):
        self._wrapped = wrapped
        self._remaining = fail_after_lines

    def __enter__(self):
        self._wrapped.__enter__()
        return self

    def __exit__(self, exc_type, exc, tb):
        return self._wrapped.__exit__(exc_type, exc, tb)

    def __iter__(self):
        return self

    def __next__(self):
        if self._remaining == 0:
            raise OSError("Simulated streaming I/O failure")
        self._remaining -= 1
        return next(self._wrapped)


class TestPOSReaderAndPipelineFailures(unittest.TestCase):

    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.source = self.root / "pos_transactions.csv"
        self.manifest = self.root / "source_manifest.json"
        self.staging = self.root / "staging"
        self.valid_rows = [
            [
                "TXN001", str(ordinal), "POS001", "",
                "STORE001", "1000978", "2",
                "125.50", "2019-10-01T10:00:00+00:00"
            ]
            for ordinal in range(1, 3)
        ]

    def _write_source(self, raw_bytes):
        self.source.write_bytes(raw_bytes)
        payload = {
            "files": [
                {
                    "filename": self.source.name,
                    "size_bytes": self.source.stat().st_size,
                    "sha256": fingerprint(self.source)
                }
            ]
        }
        self.manifest.write_text(json.dumps(payload), encoding="utf-8")

    def _csv_bytes(self, rows):
        header = ",".join(POS_FIELDS)
        lines = [header, *(",".join(row) for row in rows)]
        return ("\n".join(lines) + "\n").encode("utf-8")

    def _patch_reader(self):
        return (
            patch("src.ingestion.pos_reader.POS_SOURCE", self.source),
            patch("src.ingestion.pos_reader.SOURCE_MANIFEST", self.manifest),
        )

    def _patch_pipeline(self, batch_size=1):
        return (
            patch("src.ingestion.pos_reader.POS_SOURCE", self.source),
            patch("src.ingestion.pos_reader.SOURCE_MANIFEST", self.manifest),
            patch(
                "src.ingestion.pos_pipeline.read_pos_batches",
                side_effect=lambda: read_pos_batches(batch_size=batch_size),
            ),
            patch(
                "src.ingestion.pos_pipeline.publish_pos_batch",
                side_effect=lambda batch: publish_pos_batch(
                    batch, root=self.staging
                ),
            ),
        )

    def _snapshot(self):
        if not self.staging.exists():
            return {}
        return {
            path.relative_to(self.staging).as_posix(): path.read_bytes()
            for path in sorted(self.staging.rglob("*"))
            if path.is_file()
        }

    def test_invalid_utf8_raises(self):
        header = (",".join(POS_FIELDS) + "\n").encode("utf-8")
        bad_row = (
            b"TXN001,1,POS001,,STORE001,1000978,2,"
            b"125.50,2019-10-01T10:00:00+00:00\xff\n"
        )
        self._write_source(header + bad_row)
        p1, p2 = self._patch_reader()
        with p1, p2, self.assertRaises(UnicodeDecodeError):
            list(read_pos_batches(batch_size=10))

    def test_missing_source_file_raises(self):
        self._write_source(self._csv_bytes([self.valid_rows[0]]))
        self.source.unlink()
        p1, p2 = self._patch_reader()
        with p1, p2, self.assertRaises(FileNotFoundError):
            list(read_pos_batches(batch_size=10))

    def test_permission_denied_raises(self):
        self._write_source(self._csv_bytes([self.valid_rows[0]]))
        real_open = Path.open

        def deny_source(path_self, *args, **kwargs):
            if path_self == self.source:
                raise PermissionError("Simulated permission denied")
            return real_open(path_self, *args, **kwargs)

        p1, p2 = self._patch_reader()
        with p1, p2, patch.object(Path, "open", deny_source):
            with self.assertRaises(PermissionError):
                list(read_pos_batches(batch_size=10))

    def test_mid_stream_io_failure_raises(self):
        self._write_source(self._csv_bytes(self.valid_rows))
        real_open = Path.open

        def fail_mid_stream(path_self, *args, **kwargs):
            stream = real_open(path_self, *args, **kwargs)
            if path_self == self.source and "rb" not in args:
                return _FailingTextStream(stream, fail_after_lines=2)
            return stream

        p1, p2 = self._patch_reader()
        with p1, p2, patch.object(Path, "open", fail_mid_stream):
            gen = read_pos_batches(batch_size=1)
            first = next(gen)
            self.assertEqual(len(first), 1)
            with self.assertRaisesRegex(OSError, "Simulated streaming I/O failure"):
                next(gen)

    def test_corrupted_rows_quarantined_without_drop(self):
        bad = self.valid_rows[1].copy()
        bad[6] = "-1"
        self._write_source(self._csv_bytes([self.valid_rows[0], bad]))
        p1, p2, p3, p4 = self._patch_pipeline(batch_size=10)
        stdout = io.StringIO()
        with p1, p2, p3, p4, contextlib.redirect_stdout(stdout):
            pos_pipeline.main()
        manifests = list((self.staging / "manifests" / "pos").glob("*.json"))
        self.assertEqual(len(manifests), 1)
        manifest = json.loads(manifests[0].read_text(encoding="utf-8"))
        self.assertEqual(manifest["input_count"], 2)
        self.assertEqual(manifest["accepted_count"], 1)
        self.assertEqual(manifest["rejected_count"], 1)
        self.assertIn("POS PIPELINE RECONCILIATION: PASSED", stdout.getvalue())

    def test_partial_batch_failure_preserves_committed_and_retry_succeeds(self):
        # Transient I/O failure on batch 2 leaves batch 1 intact and retries via replay.
        self._write_source(self._csv_bytes(self.valid_rows))
        real_open = Path.open

        def fail_batch_two(path_self, *args, **kwargs):
            stream = real_open(path_self, *args, **kwargs)
            if path_self == self.source and "rb" not in args:
                return _FailingTextStream(stream, fail_after_lines=2)
            return stream

        p1, p2, p3, p4 = self._patch_pipeline(batch_size=1)
        stdout = io.StringIO()
        with p1, p2, p3, p4, patch.object(Path, "open", fail_batch_two):
            with contextlib.redirect_stdout(stdout), self.assertRaisesRegex(
                OSError, "Simulated streaming I/O failure"
            ):
                pos_pipeline.main()

        self.assertNotIn(
            "POS PIPELINE RECONCILIATION: PASSED", stdout.getvalue()
        )
        committed_after_fail = self._snapshot()
        manifests_after_fail = list(
            (self.staging / "manifests" / "pos").glob("*.json")
        )
        self.assertEqual(len(manifests_after_fail), 1)

        stdout_retry = io.StringIO()
        with p1, p2, p3, p4, contextlib.redirect_stdout(stdout_retry):
            pos_pipeline.main()
        self.assertIn(
            "POS PIPELINE RECONCILIATION: PASSED", stdout_retry.getvalue()
        )
        manifests_after_retry = list(
            (self.staging / "manifests" / "pos").glob("*.json")
        )
        self.assertEqual(len(manifests_after_retry), 2)
        for key, content in committed_after_fail.items():
            self.assertEqual(content, (self.staging / key).read_bytes())

        # Buffered text decoding (8 KB default chunk) hits invalid UTF-8 in this small
        # fixture before yielding batch 1, so no manifests or objects are added at all.
        committed_after_retry = self._snapshot()
        before_manifests = {
            p.name for p in (self.staging / "manifests" / "pos").glob("*.json")
        }
        corrupt = (
            self._csv_bytes([self.valid_rows[0]])
            + b"TXN001,2,POS001,,STORE001,1000978,2,125.50,\xff\n"
        )
        self._write_source(corrupt)
        corrupt_sha = fingerprint(self.source)
        corrupt_batch1 = pos_batch_id(corrupt_sha, 1, 1, "1.0")
        corrupt_batch2 = pos_batch_id(corrupt_sha, 2, 2, "1.0")
        stdout_utf8 = io.StringIO()
        with p1, p2, p3, p4, contextlib.redirect_stdout(stdout_utf8):
            with self.assertRaises(UnicodeDecodeError):
                pos_pipeline.main()
        self.assertNotIn(
            "POS PIPELINE RECONCILIATION: PASSED", stdout_utf8.getvalue()
        )
        after_manifests = {
            p.name for p in (self.staging / "manifests" / "pos").glob("*.json")
        }
        new_manifests = after_manifests - before_manifests
        self.assertEqual(new_manifests, set())
        self.assertFalse(
            (self.staging / "manifests" / "pos" / f"{corrupt_batch1}.json").exists()
        )
        self.assertFalse(
            (self.staging / "manifests" / "pos" / f"{corrupt_batch2}.json").exists()
        )
        self.assertEqual(committed_after_retry, self._snapshot())


if __name__ == "__main__":
    unittest.main()
