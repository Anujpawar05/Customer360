import csv
import gzip
import hashlib
import io
import json
import unittest
from unittest.mock import patch
from pathlib import Path
from tempfile import TemporaryDirectory

from src.ingestion.warehouse_manifest import (
    validate_manifest,
    validate_object
)
from src.ingestion.mobile_serializer import (
    RAW_FIELDS,
    QUARANTINE_FIELDS
)
from src.ingestion.config import CONTRACT_VERSION
from src.utils.lineage import mobile_batch_id
from src.utils.storage import write_gzip_csv


class TestWarehouseManifest(unittest.TestCase):

    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)

        self.root = Path(directory.name)
        self.checksum = "a" * 64

        self.batch_id = mobile_batch_id(
            self.checksum, 1, 1, CONTRACT_VERSION
        )

        raw_key = (
            f"raw/mobile/{self.batch_id}/records.csv.gz"
        )

        quarantine_key = (
            f"quarantine/mobile/{self.batch_id}/records.csv.gz"
        )

        self.raw_path = self.root / raw_key
        self.quarantine_path = self.root / quarantine_key

        raw = write_gzip_csv(
            self.raw_path,
            RAW_FIELDS,
            [{field: "fixture" for field in RAW_FIELDS}]
        )

        quarantine = write_gzip_csv(
            self.quarantine_path,
            QUARANTINE_FIELDS,
            []
        )

        raw["object_key"] = raw_key
        quarantine["object_key"] = quarantine_key

        self.manifest = {
            "manifest_version": 1,
            "source_system": "mobile",
            "contract_version": CONTRACT_VERSION,
            "batch_id": self.batch_id,
            "source_file_sha256": self.checksum,
            "start_ordinal": 1,
            "end_ordinal": 1,
            "input_count": 1,
            "accepted_count": 1,
            "rejected_count": 0,
            "objects": {
                "raw": raw,
                "quarantine": quarantine
            }
        }

        self.path = (
            self.root / "manifests/mobile" /
            f"{self.batch_id}.json"
        )

        self.path.parent.mkdir(parents=True)
        self.save_manifest()

    def save_manifest(self):
        self.path.write_text(
            json.dumps(self.manifest),
            encoding="utf-8"
        )

    def test_valid_manifest(self):
        self.assertEqual(
            validate_manifest(self.path, self.root),
            self.manifest
        )

    def test_invalid_source(self):
        self.manifest["source_system"] = "unknown"
        self.save_manifest()

        with self.assertRaises(ValueError):
            validate_manifest(self.path, self.root)

    def test_invalid_batch_id(self):
        self.manifest["batch_id"] = "invalid"
        self.save_manifest()

        with self.assertRaises(ValueError):
            validate_manifest(self.path, self.root)

    def test_deterministic_identity_mismatch(self):
        self.manifest["source_file_sha256"] = "b" * 64
        self.save_manifest()

        with self.assertRaisesRegex(
            ValueError, "Deterministic batch identity mismatch"
        ):
            validate_manifest(self.path, self.root)

    def test_invalid_contract_version(self):
        self.manifest["contract_version"] = "999.0"
        self.save_manifest()

        with self.assertRaises(ValueError):
            validate_manifest(self.path, self.root)

    def test_invalid_manifest_version(self):
        self.manifest["manifest_version"] = 99
        self.save_manifest()

        with self.assertRaises(ValueError):
            validate_manifest(self.path, self.root)

    def test_count_reconciliation(self):
        self.manifest["input_count"] = 2
        self.save_manifest()

        with self.assertRaisesRegex(
            ValueError, "Manifest reconciliation failed"
        ):
            validate_manifest(self.path, self.root)

    def test_invalid_count(self):
        self.manifest["accepted_count"] = -1
        self.save_manifest()

        with self.assertRaises(ValueError):
            validate_manifest(self.path, self.root)

    def test_missing_object(self):
        self.raw_path.unlink()

        with self.assertRaises(ValueError):
            validate_manifest(self.path, self.root)

    def test_corrupted_object(self):
        original = self.raw_path.read_bytes()

        corrupted = bytes([
            original[0] ^ 1
        ]) + original[1:]

        self.raw_path.write_bytes(corrupted)

        with self.assertRaisesRegex(
            ValueError, "Object checksum mismatch"
        ):
            validate_manifest(self.path, self.root)

    def test_object_size_mismatch(self):
        self.manifest["objects"]["raw"]["size_bytes"] += 1
        self.save_manifest()

        with self.assertRaisesRegex(
            ValueError, "Object size mismatch"
        ):
            validate_manifest(self.path, self.root)

    def test_unsafe_object_key(self):
        self.manifest["objects"]["raw"]["object_key"] = (
            "../../invalid.csv.gz"
        )

        self.save_manifest()

        with self.assertRaises(ValueError):
            validate_manifest(self.path, self.root)

    def test_missing_quarantine_metadata(self):
        del self.manifest["objects"]["quarantine"]
        self.save_manifest()

        with self.assertRaises(ValueError):
            validate_manifest(self.path, self.root)

    def test_physical_record_count_mismatch(self):
        metadata = dict(self.manifest["objects"]["raw"])
        metadata["record_count"] = 2

        with self.assertRaisesRegex(
            ValueError, "Physical record count mismatch"
        ):
            validate_object(
                self.root,
                metadata,
                metadata["object_key"],
                2,
                len(RAW_FIELDS)
            )

    def test_header_width_mismatch(self):
        metadata = self.manifest["objects"]["raw"]

        with self.assertRaisesRegex(
            ValueError, "Header width mismatch"
        ):
            validate_object(
                self.root,
                metadata,
                metadata["object_key"],
                1,
                len(RAW_FIELDS) + 1
            )

    def _write_custom_object(self, key, raw_bytes, record_count):
        target = self.root / key
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(raw_bytes)
        return {
            "filename": "records.csv.gz",
            "object_key": key,
            "record_count": record_count,
            "size_bytes": len(raw_bytes),
            "sha256": hashlib.sha256(raw_bytes).hexdigest(),
        }

    def test_header_only_object_valid(self):
        metadata = self.manifest["objects"]["quarantine"]
        validate_object(
            self.root,
            metadata,
            metadata["object_key"],
            0,
            len(QUARANTINE_FIELDS),
        )

    def test_missing_and_extra_csv_columns_rejected(self):
        header_line = ",".join(RAW_FIELDS)
        short_row = ",".join(["x"] * (len(RAW_FIELDS) - 1))
        long_row = ",".join(["x"] * (len(RAW_FIELDS) + 1))

        for name, csv_text in (
            ("missing_col", f"{header_line}\n{short_row}\n"),
            ("extra_col", f"{header_line}\n{long_row}\n"),
        ):
            key = f"raw/mobile/{name}/records.csv.gz"
            buf = io.BytesIO()
            with gzip.GzipFile(filename="", fileobj=buf, mode="wb", mtime=0) as gz:
                gz.write(csv_text.encode("utf-8"))
            metadata = self._write_custom_object(key, buf.getvalue(), 1)
            with self.subTest(name=name):
                with self.assertRaisesRegex(
                    ValueError, f"Invalid CSV record width: {key}"
                ):
                    validate_object(self.root, metadata, key, 1, len(RAW_FIELDS))

    def test_quoted_commas_and_embedded_newlines_valid(self):
        key = "raw/mobile/quoted/records.csv.gz"
        row_values = ["fixture" for _ in RAW_FIELDS]
        row_values[0] = '2019-10-01, "quoted"\nembedded-newline'
        path = self.root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        with gzip.GzipFile(path, "wb", mtime=0) as gz:
            with io.TextIOWrapper(gz, encoding="utf-8", newline="") as text:
                writer = csv.writer(text, lineterminator="\n")
                writer.writerow(RAW_FIELDS)
                writer.writerow(row_values)
        raw_bytes = path.read_bytes()
        metadata = {
            "filename": "records.csv.gz",
            "object_key": key,
            "record_count": 1,
            "size_bytes": len(raw_bytes),
            "sha256": hashlib.sha256(raw_bytes).hexdigest(),
        }
        validate_object(self.root, metadata, key, 1, len(RAW_FIELDS))

    def test_invalid_utf8_empty_header_and_corrupt_gzip_rejected(self):
        header_bytes = (",".join(RAW_FIELDS) + "\n").encode("utf-8")
        bad_utf8_csv = header_bytes + (",".join(["x"] * (len(RAW_FIELDS) - 1)) + ",\xff\n").encode("latin-1")
        buf = io.BytesIO()
        with gzip.GzipFile(filename="", fileobj=buf, mode="wb", mtime=0) as gz:
            gz.write(bad_utf8_csv)
        key_utf8 = "raw/mobile/bad_utf8/records.csv.gz"
        meta_utf8 = self._write_custom_object(key_utf8, buf.getvalue(), 1)
        with self.assertRaises(UnicodeDecodeError):
            validate_object(self.root, meta_utf8, key_utf8, 1, len(RAW_FIELDS))

        valid_gz = self.raw_path.read_bytes()
        key_trunc = "raw/mobile/truncated/records.csv.gz"
        meta_trunc = self._write_custom_object(key_trunc, valid_gz[:-4], 1)
        with self.assertRaises((EOFError, gzip.BadGzipFile, OSError)):
            validate_object(self.root, meta_trunc, key_trunc, 1, len(RAW_FIELDS))

        key_badgz = "raw/mobile/not_gzip/records.csv.gz"
        meta_badgz = self._write_custom_object(key_badgz, b"plain text not gzip", 1)
        with self.assertRaises(gzip.BadGzipFile):
            validate_object(self.root, meta_badgz, key_badgz, 1, len(RAW_FIELDS))

        empty_buf = io.BytesIO()
        with gzip.GzipFile(filename="", fileobj=empty_buf, mode="wb", mtime=0):
            pass
        key_empty = "raw/mobile/empty_csv/records.csv.gz"
        meta_empty = self._write_custom_object(key_empty, empty_buf.getvalue(), 0)
        with self.assertRaisesRegex(ValueError, f"Missing CSV header: {key_empty}"):
            validate_object(self.root, meta_empty, key_empty, 0, len(RAW_FIELDS))

    def test_invalid_object_fingerprint_format_rejected(self):
        for bad_sha in ("invalid", "A" * 64, "a" * 63):
            metadata = dict(self.manifest["objects"]["raw"], sha256=bad_sha)
            with self.subTest(bad_sha=bad_sha):
                with self.assertRaisesRegex(ValueError, "Invalid object checksum"):
                    validate_object(
                        self.root,
                        metadata,
                        metadata["object_key"],
                        1,
                        len(RAW_FIELDS),
                    )

    def test_direct_external_manifest_rejected_before_read(self):
        with TemporaryDirectory() as outside_dir:
            outside_file = Path(outside_dir) / f"{self.batch_id}.json"
            outside_file.write_text(self.path.read_text(encoding="utf-8"), encoding="utf-8")

            with patch.object(Path, "read_text", autospec=True) as mock_read:
                with self.assertRaisesRegex(ValueError, "Manifest path mismatch"):
                    validate_manifest(outside_file, self.root)
                mock_read.assert_not_called()

    def test_manifest_resolved_outside_root_rejected_before_read(self):
        with TemporaryDirectory() as outside_dir:
            outside_file = (Path(outside_dir) / f"{self.batch_id}.json").resolve()
            outside_file.write_text(self.path.read_text(encoding="utf-8"), encoding="utf-8")
            real_resolve = Path.resolve
            manifest_expected = self.root / "manifests" / "mobile" / f"{self.batch_id}.json"

            def fake_resolve(path_obj, *args, **kwargs):
                if path_obj == self.path or path_obj == manifest_expected:
                    return outside_file
                return real_resolve(path_obj, *args, **kwargs)

            with patch.object(Path, "resolve", autospec=True, side_effect=fake_resolve):
                with patch.object(Path, "read_text", autospec=True) as mock_read:
                    with self.assertRaisesRegex(ValueError, "Manifest path mismatch"):
                        validate_manifest(self.path, self.root)
                    mock_read.assert_not_called()

    def test_symlink_escape_manifest_rejected_before_read(self):
        with TemporaryDirectory() as outside_dir:
            outside_file = Path(outside_dir) / f"{self.batch_id}.json"
            outside_file.write_text(self.path.read_text(encoding="utf-8"), encoding="utf-8")
            self.path.unlink()
            try:
                self.path.symlink_to(outside_file)
            except OSError as exc:
                if getattr(exc, "winerror", None) == 1314 or isinstance(exc, PermissionError):
                    self.skipTest(f"OS symbolic-link privilege unavailable: {exc}")
                raise

            with patch.object(Path, "read_text", autospec=True) as mock_read:
                with self.assertRaisesRegex(ValueError, "Manifest path mismatch"):
                    validate_manifest(self.path, self.root)
                mock_read.assert_not_called()

    def test_malformed_authorized_manifest_rejected(self):
        self.path.write_text("{malformed json", encoding="utf-8")
        with self.assertRaises(json.JSONDecodeError):
            validate_manifest(self.path, self.root)


if __name__ == "__main__":
    unittest.main()
