import contextlib
import csv
import io
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from src.ingestion.web_pipeline import run_web_ingestion
from src.ingestion.web_publisher import publish_web_batch
from src.ingestion.web_reader import EXPECTED_HEADER, read_web_batches
from src.utils.lineage import web_occurrence_key
from src.utils.storage import fingerprint


class TestWebPublisher(unittest.TestCase):

    def setUp(self):
        checksum = "a" * 64

        valid = [
            "2019-10-01 12:00:00 UTC",
            "view", "1000978",
            "2053013552226107603",
            "electronics", "test_brand",
            "199.99", "33869381", ""
        ]

        invalid = valid.copy()
        invalid[6] = "-100"

        self.batch = [
            {
                "source_file_sha256": checksum,
                "source_record_ordinal": i,
                "source_occurrence_key": web_occurrence_key(
                    checksum, i
                ),
                "values": row
            }
            for i, row in enumerate([valid, invalid], 1)
        ]

    def test_publication_and_retry(self):
        with TemporaryDirectory() as directory:
            first = publish_web_batch(self.batch, directory)
            second = publish_web_batch(self.batch, directory)

            self.assertEqual(first, second)
            self.assertEqual(first["accepted_count"], 1)
            self.assertEqual(first["rejected_count"], 1)

    def test_incomplete_batch_recovery(self):
        with TemporaryDirectory() as directory:
            manifest = publish_web_batch(self.batch, directory)

            path = (
                Path(directory) / "manifests" / "web"
                / f"{manifest['batch_id']}.json"
            )

            path.unlink()

            recovered = publish_web_batch(self.batch, directory)

            self.assertEqual(manifest, recovered)
            self.assertTrue(path.exists())

    def test_corrupted_object(self):
        with TemporaryDirectory() as directory:
            manifest = publish_web_batch(self.batch, directory)

            path = (
                Path(directory)
                / manifest["objects"]["raw"]["object_key"]
            )

            path.write_bytes(b"corrupted")

            with self.assertRaises(RuntimeError):
                publish_web_batch(self.batch, directory)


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


class TestWebReaderAndPipelineFailures(unittest.TestCase):

    def setUp(self):
        self.directory = TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.root = Path(self.directory.name)
        self.source = self.root / "web_events.csv"
        self.manifest = self.root / "source_manifest.json"
        self.staging = self.root / "staging"
        self.valid_row = [
            "2019-10-01 12:00:00 UTC",
            "view", "1000978",
            "2053013552226107603",
            "electronics", "test_brand",
            "199.99", "33869381", ""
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
        header = ",".join(EXPECTED_HEADER)
        lines = [header, *(",".join(row) for row in rows)]
        return ("\n".join(lines) + "\n").encode("utf-8")

    def _patch_reader_sources(self):
        return (
            patch("src.ingestion.web_reader.WEB_SOURCE", self.source),
            patch("src.ingestion.web_reader.SOURCE_MANIFEST", self.manifest),
            patch("src.ingestion.web_pipeline.WEB_SOURCE", self.source),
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
        header = (",".join(EXPECTED_HEADER) + "\n").encode("utf-8")
        bad_row = (
            b"2019-10-01 12:00:00 UTC,view,1000978,2053013552226107603,"
            b"electronics,test_brand,199.99,33869381,\xff\n"
        )
        self._write_source(header + bad_row)
        p1, p2, _ = self._patch_reader_sources()
        with p1, p2, self.assertRaises(UnicodeDecodeError):
            list(read_web_batches(1, batch_size=10))

    def test_missing_source_file_raises(self):
        self._write_source(self._csv_bytes([self.valid_row]))
        self.source.unlink()
        p1, p2, _ = self._patch_reader_sources()
        with p1, p2, self.assertRaises(FileNotFoundError):
            list(read_web_batches(1, batch_size=10))

    def test_permission_denied_raises(self):
        self._write_source(self._csv_bytes([self.valid_row]))
        real_open = Path.open

        def deny_source(path_self, *args, **kwargs):
            if path_self == self.source:
                raise PermissionError("Simulated permission denied")
            return real_open(path_self, *args, **kwargs)

        p1, p2, _ = self._patch_reader_sources()
        with p1, p2, patch.object(Path, "open", deny_source):
            with self.assertRaises(PermissionError):
                list(read_web_batches(1, batch_size=10))

    def test_mid_stream_io_failure_raises(self):
        self._write_source(self._csv_bytes([self.valid_row, self.valid_row]))
        real_open = Path.open

        def fail_mid_stream(path_self, *args, **kwargs):
            stream = real_open(path_self, *args, **kwargs)
            if path_self == self.source and "rb" not in args:
                return _FailingTextStream(stream, fail_after_lines=2)
            return stream

        p1, p2, _ = self._patch_reader_sources()
        with p1, p2, patch.object(Path, "open", fail_mid_stream):
            gen = read_web_batches(2, batch_size=1)
            first = next(gen)
            self.assertEqual(len(first), 1)
            with self.assertRaisesRegex(OSError, "Simulated streaming I/O failure"):
                next(gen)

    def test_corrupted_rows_quarantined_without_drop(self):
        bad_row = self.valid_row.copy()
        bad_row[6] = "-100"
        self._write_source(self._csv_bytes([self.valid_row, bad_row]))
        p1, p2, p3 = self._patch_reader_sources()
        stdout = io.StringIO()
        with p1, p2, p3, contextlib.redirect_stdout(stdout):
            run_web_ingestion(2, staging_dir=self.staging)
        manifests = list((self.staging / "manifests" / "web").glob("*.json"))
        self.assertEqual(len(manifests), 1)
        manifest = json.loads(manifests[0].read_text(encoding="utf-8"))
        self.assertEqual(manifest["input_count"], 2)
        self.assertEqual(manifest["accepted_count"], 1)
        self.assertEqual(manifest["rejected_count"], 1)
        self.assertIn("Web ingestion: SUCCESS", stdout.getvalue())

    def test_corrupted_csv_fails_preserving_prior_batch_and_retry_succeeds(self):
        self._write_source(self._csv_bytes([self.valid_row]))
        p1, p2, p3 = self._patch_reader_sources()
        with p1, p2, p3, contextlib.redirect_stdout(io.StringIO()):
            run_web_ingestion(1, staging_dir=self.staging)
        baseline = self._snapshot()
        self.assertEqual(
            len(list((self.staging / "manifests" / "web").glob("*.json"))),
            1
        )

        # Malformed unclosed CSV quote fails strict parsing without committing anything new.
        malformed = self._csv_bytes([self.valid_row]) + b'"unclosed_quote\n'
        self._write_source(malformed)
        stdout = io.StringIO()
        with p1, p2, p3, contextlib.redirect_stdout(stdout):
            with self.assertRaises(csv.Error):
                run_web_ingestion(2, staging_dir=self.staging)
        self.assertNotIn("Web ingestion: SUCCESS", stdout.getvalue())
        self.assertEqual(baseline, self._snapshot())

        # Corrected input succeeds and replays cleanly.
        self._write_source(self._csv_bytes([self.valid_row, self.valid_row]))
        stdout_retry = io.StringIO()
        with p1, p2, p3, contextlib.redirect_stdout(stdout_retry):
            run_web_ingestion(2, staging_dir=self.staging)
            run_web_ingestion(2, staging_dir=self.staging)
        self.assertIn("Web ingestion: SUCCESS", stdout_retry.getvalue())
        for key, content in baseline.items():
            self.assertEqual(content, (self.staging / key).read_bytes())
        self.assertEqual(
            len(list((self.staging / "manifests" / "web").glob("*.json"))),
            2
        )
