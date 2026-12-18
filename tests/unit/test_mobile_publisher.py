import contextlib
import csv
import gzip
import io
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from src.ingestion import mobile_pipeline
from src.ingestion.mobile_reader import (
    parse_mobile_line,
    read_mobile_batches,
)
from src.ingestion.mobile_publisher import publish_mobile_batch
from src.ingestion.mobile_manifest import build_mobile_manifest
from src.utils.lineage import mobile_batch_id, mobile_occurrence_key
from src.utils.storage import fingerprint


class TestMobilePublisher(unittest.TestCase):

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)

        self.root = Path(directory.name)
        self.checksum = "a" * 64

        self.batch = []

        for ordinal in range(1, 3):
            original = json.dumps({
                "event_id": f"EVT{ordinal:09d}",
                "app_user_id": "APP001",
                "email": None,
                "session_id": "SES001",
                "event_type": "view",
                "product_id": 1000978,
                "price": 125.50,
                "device_type": "Android",
                "event_time": "2019-10-01T10:00:00+00:00"
            })

            values, errors = parse_mobile_line(original)

            self.batch.append({
                "source_file_sha256": self.checksum,
                "source_record_ordinal": ordinal,
                "source_occurrence_key": mobile_occurrence_key(
                    self.checksum, ordinal
                ),
                "original_line": original,
                "values": values,
                "parse_errors": errors
            })

    def snapshot(self):
        return {
            p.relative_to(self.root): (
                fingerprint(p),
                p.stat().st_mtime_ns
            )
            for p in self.root.rglob("*")
            if p.is_file()
        }

    def test_publication_and_replay(self):
        manifest = publish_mobile_batch(
            self.batch, self.root
        )

        self.assertEqual(manifest["input_count"], 2)
        self.assertEqual(manifest["accepted_count"], 2)
        self.assertEqual(manifest["rejected_count"], 0)

        before = self.snapshot()
        self.assertEqual(len(before), 3)

        replayed = publish_mobile_batch(
            self.batch, self.root
        )

        self.assertEqual(manifest, replayed)
        self.assertEqual(before, self.snapshot())

    def test_object_integrity(self):
        manifest = publish_mobile_batch(
            self.batch, self.root
        )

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
        manifest = publish_mobile_batch(
            self.batch, self.root
        )

        manifest_path = (
            self.root / "manifests/mobile" /
            f"{manifest['batch_id']}.json"
        )

        quarantine = (
            self.root /
            manifest["objects"]["quarantine"]["object_key"]
        )

        raw = (
            self.root /
            manifest["objects"]["raw"]["object_key"]
        )

        before = (fingerprint(raw), raw.stat().st_mtime_ns)

        manifest_path.unlink()
        quarantine.unlink()

        recovered = publish_mobile_batch(
            self.batch, self.root
        )

        self.assertEqual(manifest, recovered)
        self.assertTrue(manifest_path.is_file())
        self.assertTrue(quarantine.is_file())

        self.assertEqual(
            before,
            (fingerprint(raw), raw.stat().st_mtime_ns)
        )

    def test_corrupted_object(self):
        manifest = publish_mobile_batch(
            self.batch, self.root
        )

        raw = (
            self.root /
            manifest["objects"]["raw"]["object_key"]
        )

        raw.write_bytes(b"CORRUPTED")
        before = self.snapshot()

        with self.assertRaises(RuntimeError):
            publish_mobile_batch(self.batch, self.root)

        self.assertEqual(before, self.snapshot())

    def test_invalid_lineage(self):
        self.batch[0]["source_record_ordinal"] = 999

        with self.assertRaises(ValueError):
            publish_mobile_batch(self.batch, self.root)

        self.assertFalse(self.snapshot())

    def test_empty_batch(self):
        with self.assertRaises(ValueError):
            publish_mobile_batch([], self.root)

        self.assertFalse(self.snapshot())

    def test_mixed_batch(self):
        original = '{"event_id":'
        values, errors = parse_mobile_line(original)

        self.batch[0].update({
            "original_line": original,
            "values": values,
            "parse_errors": errors
        })

        manifest = publish_mobile_batch(
            self.batch, self.root
        )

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
        self.assertEqual(rows[0]["original_line"], original)
        self.assertIn(
            "INVALID_JSON", json.loads(rows[0]["errors"])
        )

    def test_manifest_count_mismatch(self):
        metadata = {
            "record_count": 0,
            "size_bytes": 100,
            "sha256": self.checksum
        }

        with self.assertRaises(ValueError):
            build_mobile_manifest(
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
            build_mobile_manifest(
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


class TestMobileReaderAndPipelineFailures(unittest.TestCase):

    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.source = self.root / "mobile_events.jsonl"
        self.manifest = self.root / "source_manifest.json"
        self.staging = self.root / "staging"
        self.valid_lines = [
            json.dumps({
                "event_id": f"EVT{ordinal:09d}",
                "app_user_id": "APP001",
                "email": None,
                "session_id": "SES001",
                "event_type": "view",
                "product_id": 1000978,
                "price": 125.50,
                "device_type": "Android",
                "event_time": "2019-10-01T10:00:00+00:00"
            })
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

    def _patch_reader(self):
        return (
            patch("src.ingestion.mobile_reader.MOBILE_SOURCE", self.source),
            patch("src.ingestion.mobile_reader.SOURCE_MANIFEST", self.manifest),
        )

    def _patch_pipeline(self, batch_size=1):
        return (
            patch("src.ingestion.mobile_reader.MOBILE_SOURCE", self.source),
            patch("src.ingestion.mobile_reader.SOURCE_MANIFEST", self.manifest),
            patch(
                "src.ingestion.mobile_pipeline.read_mobile_batches",
                side_effect=lambda: read_mobile_batches(batch_size=batch_size),
            ),
            patch(
                "src.ingestion.mobile_pipeline.publish_mobile_batch",
                side_effect=lambda batch: publish_mobile_batch(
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
        self._write_source(b'{"event_id":"\xff"}\n')
        p1, p2 = self._patch_reader()
        with p1, p2, self.assertRaises(UnicodeDecodeError):
            list(read_mobile_batches(batch_size=10))

    def test_missing_source_file_raises(self):
        self._write_source((self.valid_lines[0] + "\n").encode("utf-8"))
        self.source.unlink()
        p1, p2 = self._patch_reader()
        with p1, p2, self.assertRaises(FileNotFoundError):
            list(read_mobile_batches(batch_size=10))

    def test_permission_denied_raises(self):
        self._write_source((self.valid_lines[0] + "\n").encode("utf-8"))
        real_open = Path.open

        def deny_source(path_self, *args, **kwargs):
            if path_self == self.source:
                raise PermissionError("Simulated permission denied")
            return real_open(path_self, *args, **kwargs)

        p1, p2 = self._patch_reader()
        with p1, p2, patch.object(Path, "open", deny_source):
            with self.assertRaises(PermissionError):
                list(read_mobile_batches(batch_size=10))

    def test_mid_stream_io_failure_raises(self):
        payload = ("\n".join(self.valid_lines) + "\n").encode("utf-8")
        self._write_source(payload)
        real_open = Path.open

        def fail_mid_stream(path_self, *args, **kwargs):
            stream = real_open(path_self, *args, **kwargs)
            if path_self == self.source and "rb" not in args:
                return _FailingTextStream(stream, fail_after_lines=1)
            return stream

        p1, p2 = self._patch_reader()
        with p1, p2, patch.object(Path, "open", fail_mid_stream):
            gen = read_mobile_batches(batch_size=1)
            first = next(gen)
            self.assertEqual(len(first), 1)
            with self.assertRaisesRegex(OSError, "Simulated streaming I/O failure"):
                next(gen)

    def test_corrupted_jsonl_quarantined_without_drop(self):
        lines = [
            self.valid_lines[0],
            '{"event_id":',
            '{"event_id":"E1","event_id":"E2"}',
            '{"event_id":"E3","price":NaN}'
        ]
        self._write_source(("\n".join(lines) + "\n").encode("utf-8"))
        p1, p2, p3, p4 = self._patch_pipeline(batch_size=10)
        stdout = io.StringIO()
        with p1, p2, p3, p4, contextlib.redirect_stdout(stdout):
            mobile_pipeline.main()
        manifests = list(
            (self.staging / "manifests" / "mobile").glob("*.json")
        )
        self.assertEqual(len(manifests), 1)
        manifest = json.loads(manifests[0].read_text(encoding="utf-8"))
        self.assertEqual(manifest["input_count"], 4)
        self.assertEqual(manifest["accepted_count"], 1)
        self.assertEqual(manifest["rejected_count"], 3)
        self.assertIn(
            "MOBILE PIPELINE RECONCILIATION: PASSED", stdout.getvalue()
        )

    def test_partial_batch_failure_preserves_committed_and_retry_succeeds(self):
        self._write_source(("\n".join(self.valid_lines) + "\n").encode("utf-8"))
        real_open = Path.open

        def fail_line_two(path_self, *args, **kwargs):
            stream = real_open(path_self, *args, **kwargs)
            if path_self == self.source and "rb" not in args:
                return _FailingTextStream(stream, fail_after_lines=1)
            return stream

        p1, p2, p3, p4 = self._patch_pipeline(batch_size=1)
        stdout = io.StringIO()
        with p1, p2, p3, p4, patch.object(Path, "open", fail_line_two):
            with contextlib.redirect_stdout(stdout), self.assertRaisesRegex(
                OSError, "Simulated streaming I/O failure"
            ):
                mobile_pipeline.main()

        self.assertNotIn(
            "MOBILE PIPELINE RECONCILIATION: PASSED", stdout.getvalue()
        )
        committed_after_fail = self._snapshot()
        self.assertEqual(
            len(list((self.staging / "manifests" / "mobile").glob("*.json"))),
            1
        )

        stdout_retry = io.StringIO()
        with p1, p2, p3, p4, contextlib.redirect_stdout(stdout_retry):
            mobile_pipeline.main()
        self.assertIn(
            "MOBILE PIPELINE RECONCILIATION: PASSED", stdout_retry.getvalue()
        )
        self.assertEqual(
            len(list((self.staging / "manifests" / "mobile").glob("*.json"))),
            2
        )
        for key, content in committed_after_fail.items():
            self.assertEqual(content, (self.staging / key).read_bytes())

        # Buffered text decoding (8 KB default chunk) hits invalid UTF-8 in this small
        # fixture before yielding batch 1, so no manifests or objects are added at all.
        committed_after_retry = self._snapshot()
        before_manifests = {
            p.name for p in (self.staging / "manifests" / "mobile").glob("*.json")
        }
        corrupt = (self.valid_lines[0] + "\n").encode("utf-8") + b'{"bad":"\xff"}\n'
        self._write_source(corrupt)
        corrupt_sha = fingerprint(self.source)
        corrupt_batch1 = mobile_batch_id(corrupt_sha, 1, 1, "1.0")
        corrupt_batch2 = mobile_batch_id(corrupt_sha, 2, 2, "1.0")
        stdout_utf8 = io.StringIO()
        with p1, p2, p3, p4, contextlib.redirect_stdout(stdout_utf8):
            with self.assertRaises(UnicodeDecodeError):
                mobile_pipeline.main()
        self.assertNotIn(
            "MOBILE PIPELINE RECONCILIATION: PASSED", stdout_utf8.getvalue()
        )
        after_manifests = {
            p.name for p in (self.staging / "manifests" / "mobile").glob("*.json")
        }
        new_manifests = after_manifests - before_manifests
        self.assertEqual(new_manifests, set())
        self.assertFalse(
            (self.staging / "manifests" / "mobile" / f"{corrupt_batch1}.json").exists()
        )
        self.assertFalse(
            (self.staging / "manifests" / "mobile" / f"{corrupt_batch2}.json").exists()
        )
        self.assertEqual(committed_after_retry, self._snapshot())


if __name__ == "__main__":
    unittest.main()
