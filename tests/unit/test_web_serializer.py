import csv
import gzip
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from src.ingestion.web_serializer import (
    RAW_FIELDS,
    QUARANTINE_FIELDS,
    serialize_accepted,
    serialize_accepted_row,
    serialize_rejected,
    serialize_rejected_row,
)
from src.utils.storage import write_gzip_csv, write_gzip_csv_rows


class TestWebSerializer(unittest.TestCase):

    def setUp(self):
        self.record = {
            "source_system": "web",
            "is_synthetic": False,
            "contract_version": "1.0",
            "source_file_sha256": "a" * 64,
            "source_record_ordinal": 1,
            "source_occurrence_key": "b" * 64,
            "values": [
                "2019-10-01 12:00:00 UTC",
                "view", "1000978",
                "2053013552226107603",
                "electronics", "",
                "199.90", "33869381", ""
            ],
            "errors": [],
            "warnings": ["MISSING_BRAND", "MISSING_SESSION"]
        }

    def test_accepted_serialization(self):
        row = serialize_accepted(self.record, "test_batch")

        self.assertEqual(set(row), set(RAW_FIELDS))
        self.assertEqual(row["price"], "199.90")
        self.assertEqual(row["brand"], "")
        self.assertEqual(row["batch_id"], "test_batch")
        self.assertEqual(row["source_record_ordinal"], 1)
        self.assertEqual(
            json.loads(row["warnings"]),
            self.record["warnings"]
        )

    def test_rejected_serialization(self):
        self.record["values"] = ["invalid"]
        self.record["errors"] = ["INVALID_COLUMN_COUNT"]

        row = serialize_rejected(self.record, "test_batch")

        self.assertEqual(set(row), set(QUARANTINE_FIELDS))
        self.assertEqual(
            json.loads(row["original_values"]), ["invalid"]
        )
        self.assertEqual(
            json.loads(row["errors"]), ["INVALID_COLUMN_COUNT"]
        )
        self.assertEqual(
            row["source_occurrence_key"], "b" * 64
        )

    def test_positional_raw_and_quarantine_gzip_byte_equality(self):
        accepted_records = [
            {
                **self.record,
                "source_record_ordinal": 1,
                "source_occurrence_key": "1" * 64,
                "values": [
                    "2019-10-01 12:00:00 UTC",
                    "view",
                    "1000978",
                    "2053013552226107603",
                    'electronics, "audio"\nline2',
                    None,
                    "199.9000",
                    "33869381",
                    "caf\u00e9-\u2603",
                ],
                "warnings": [],
            },
            {
                **self.record,
                "source_record_ordinal": 2,
                "source_occurrence_key": "2" * 64,
                "warnings": ["MISSING_BRAND", "MISSING_SESSION"],
            },
        ]
        rejected_records = [
            {
                **self.record,
                "source_record_ordinal": 3,
                "source_occurrence_key": "3" * 64,
                "values": ['bad, "val"\nline', None, "caf\u00e9"],
                "errors": ["INVALID_COLUMN_COUNT", "INVALID_PRICE"],
                "warnings": ["MISSING_BRAND", "MISSING_SESSION"],
            }
        ]

        with TemporaryDirectory() as directory:
            root = Path(directory)
            raw_dict = write_gzip_csv(
                root / "raw_dict.csv.gz",
                RAW_FIELDS,
                (serialize_accepted(r, "batch_1") for r in accepted_records),
            )
            raw_pos = write_gzip_csv_rows(
                root / "raw_pos.csv.gz",
                RAW_FIELDS,
                (serialize_accepted_row(r, "batch_1") for r in accepted_records),
            )
            raw_replay = write_gzip_csv_rows(
                root / "raw_replay.csv.gz",
                RAW_FIELDS,
                (serialize_accepted_row(r, "batch_1") for r in accepted_records),
            )

            self.assertEqual(
                (root / "raw_dict.csv.gz").read_bytes(),
                (root / "raw_pos.csv.gz").read_bytes(),
            )
            self.assertEqual(
                (root / "raw_pos.csv.gz").read_bytes(),
                (root / "raw_replay.csv.gz").read_bytes(),
            )
            self.assertEqual(raw_dict["sha256"], raw_pos["sha256"])
            self.assertEqual(raw_dict["size_bytes"], raw_pos["size_bytes"])
            self.assertEqual(raw_pos["sha256"], raw_replay["sha256"])

            with gzip.open(root / "raw_pos.csv.gz", "rt", encoding="utf-8", newline="") as fh:
                decoded = list(csv.DictReader(fh))
            self.assertEqual(len(decoded), 2)
            self.assertEqual(decoded[0]["price"], "199.9000")
            self.assertEqual(decoded[0]["brand"], "")
            self.assertEqual(decoded[0]["category_code"], 'electronics, "audio"\nline2')
            self.assertEqual(decoded[0]["user_session"], "caf\u00e9-\u2603")
            self.assertEqual(json.loads(decoded[0]["warnings"]), [])
            self.assertEqual(
                json.loads(decoded[1]["warnings"]),
                ["MISSING_BRAND", "MISSING_SESSION"],
            )

            q_dict = write_gzip_csv(
                root / "q_dict.csv.gz",
                QUARANTINE_FIELDS,
                (serialize_rejected(r, "batch_1") for r in rejected_records),
            )
            q_pos = write_gzip_csv_rows(
                root / "q_pos.csv.gz",
                QUARANTINE_FIELDS,
                (serialize_rejected_row(r, "batch_1") for r in rejected_records),
            )
            self.assertEqual(
                (root / "q_dict.csv.gz").read_bytes(),
                (root / "q_pos.csv.gz").read_bytes(),
            )
            self.assertEqual(q_dict["sha256"], q_pos["sha256"])

            # Header-only empty raw and quarantine objects are byte-identical.
            empty_raw_dict = root / "empty_raw_dict.csv.gz"
            empty_raw_pos = root / "empty_raw_pos.csv.gz"
            write_gzip_csv(empty_raw_dict, RAW_FIELDS, [])
            write_gzip_csv_rows(empty_raw_pos, RAW_FIELDS, [])
            self.assertEqual(empty_raw_dict.read_bytes(), empty_raw_pos.read_bytes())

            empty_q_dict = root / "empty_q_dict.csv.gz"
            empty_q_pos = root / "empty_q_pos.csv.gz"
            write_gzip_csv(empty_q_dict, QUARANTINE_FIELDS, [])
            write_gzip_csv_rows(empty_q_pos, QUARANTINE_FIELDS, [])
            self.assertEqual(empty_q_dict.read_bytes(), empty_q_pos.read_bytes())

    def test_positional_serializer_rejects_missing_or_extra_values(self):
        missing_col = {**self.record, "values": self.record["values"][:-1]}
        extra_col = {**self.record, "values": [*self.record["values"], "unexpected"]}
        for bad in (missing_col, extra_col):
            with self.assertRaises(ValueError):
                serialize_accepted(bad, "batch_1")
            with self.assertRaises(ValueError):
                serialize_accepted_row(bad, "batch_1")