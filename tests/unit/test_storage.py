import csv
import gzip
import hashlib
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from src.utils.storage import write_gzip_csv, write_gzip_csv_rows


class TestStorage(unittest.TestCase):

    def test_gzip_roundtrip(self):
        with TemporaryDirectory() as directory:
            path = Path(directory) / "test.csv.gz"

            rows = [
                {"id": "1", "value": "hello"},
                {"id": "2", "value": "world"}
            ]

            metadata = write_gzip_csv(
                path, ["id", "value"], rows
            )

            with gzip.open(
                path, "rt", encoding="utf-8", newline=""
            ) as file:
                self.assertEqual(
                    list(csv.DictReader(file)), rows
                )

            self.assertEqual(metadata["record_count"], 2)
            self.assertEqual(
                metadata["size_bytes"], path.stat().st_size
            )
            self.assertEqual(
                metadata["sha256"],
                hashlib.sha256(path.read_bytes()).hexdigest()
            )

            second = path.with_name("second.csv.gz")

            write_gzip_csv(second, ["id", "value"], rows)

            self.assertEqual(
                path.read_bytes(), second.read_bytes()
            )

            with self.assertRaises(FileExistsError):
                write_gzip_csv(path, ["id", "value"], rows)

    def test_write_gzip_csv_rows_byte_equivalence_and_validation(self):
        fields = ["id", "text", "note", "amount"]
        dict_rows = [
            {
                "id": "1",
                "text": 'hello, "world"\nline2',
                "note": None,
                "amount": "199.9000",
            },
            {
                "id": "2",
                "text": "caf\u00e9-\u2603-\u6771\u4eac",
                "note": "",
                "amount": "0.00",
            },
        ]
        pos_rows = [[row[field] for field in fields] for row in dict_rows]

        with TemporaryDirectory() as directory:
            root = Path(directory)
            via_dict = root / "dict.csv.gz"
            via_pos = root / "pos.csv.gz"
            via_replay = root / "replay.csv.gz"

            meta_dict = write_gzip_csv(via_dict, fields, dict_rows)
            meta_pos = write_gzip_csv_rows(via_pos, fields, pos_rows)
            meta_replay = write_gzip_csv_rows(via_replay, fields, pos_rows)

            self.assertEqual(via_dict.read_bytes(), via_pos.read_bytes())
            self.assertEqual(via_pos.read_bytes(), via_replay.read_bytes())
            self.assertEqual(meta_dict["sha256"], meta_pos["sha256"])
            self.assertEqual(meta_pos["sha256"], meta_replay["sha256"])
            self.assertEqual(meta_dict["size_bytes"], meta_pos["size_bytes"])
            self.assertEqual(meta_dict["record_count"], meta_pos["record_count"])

            # Empty dataset produces byte-identical header-only gzip output.
            empty_dict = root / "empty_dict.csv.gz"
            empty_pos = root / "empty_pos.csv.gz"
            empty_dict_meta = write_gzip_csv(empty_dict, fields, [])
            empty_pos_meta = write_gzip_csv_rows(empty_pos, fields, [])
            self.assertEqual(empty_dict.read_bytes(), empty_pos.read_bytes())
            self.assertEqual(empty_dict_meta["sha256"], empty_pos_meta["sha256"])
            self.assertEqual(empty_pos_meta["record_count"], 0)

            # Missing/extra positional fields and dict rows are rejected cleanly without leaving partial files.
            for bad_rows, name in (
                ([["1", "short"]], "missing_field.csv.gz"),
                ([["1", "2", "3", "4", "extra"]], "extra_field.csv.gz"),
                ([dict_rows[0]], "dict_row.csv.gz"),
            ):
                bad_path = root / name
                with self.subTest(name=name):
                    with self.assertRaises(ValueError):
                        write_gzip_csv_rows(bad_path, fields, bad_rows)
                    self.assertFalse(bad_path.exists())

            with self.assertRaises(FileExistsError):
                write_gzip_csv_rows(via_pos, fields, pos_rows)


if __name__ == "__main__":
    unittest.main()