import json
import unittest
from decimal import Decimal

from src.ingestion.mobile_reader import parse_mobile_line
from src.ingestion.mobile_router import route_mobile_batch
from src.ingestion.mobile_serializer import (
    RAW_FIELDS,
    QUARANTINE_FIELDS,
    NULL_TOKEN,
    serialize_accepted,
    serialize_rejected
)
from src.utils.lineage import (
    mobile_occurrence_key,
    mobile_business_key,
    mobile_batch_id,
    pos_occurrence_key,
    pos_batch_id,
    web_occurrence_key,
    web_batch_id
)


class TestMobileComponents(unittest.TestCase):

    def setUp(self):
        self.checksum = "a" * 64
        self.batch_id = mobile_batch_id(
            self.checksum, 1, 1, "1.0"
        )

        self.original = (
            '{"event_id":"EVT001",'
            '"app_user_id":"APP001",'
            '"email":null,'
            '"session_id":"SES001",'
            '"event_type":"view",'
            '"product_id":1000978,'
            '"price":125.50,'
            '"device_type":"Android",'
            '"event_time":"2019-10-01T10:00:00+00:00"}'
        )

    def record(self, original):
        values, errors = parse_mobile_line(original)

        return {
            "source_file_sha256": self.checksum,
            "source_record_ordinal": 1,
            "source_occurrence_key": mobile_occurrence_key(
                self.checksum, 1
            ),
            "original_line": original,
            "values": values,
            "parse_errors": errors
        }

    def test_occurrence_identity(self):
        key = mobile_occurrence_key(self.checksum, 1)

        self.assertEqual(
            key, mobile_occurrence_key(self.checksum, 1)
        )

        self.assertNotEqual(
            key, mobile_occurrence_key(self.checksum, 2)
        )

    def test_business_identity(self):
        key = mobile_business_key("EVT001")

        self.assertEqual(
            key, mobile_business_key("EVT001")
        )

        self.assertNotEqual(
            key, mobile_business_key("EVT002")
        )

    def test_batch_identity(self):
        self.assertEqual(
            self.batch_id,
            mobile_batch_id(self.checksum, 1, 1, "1.0")
        )

        self.assertNotEqual(
            self.batch_id,
            mobile_batch_id(self.checksum, 1, 2, "1.0")
        )

        self.assertNotEqual(
            self.batch_id,
            mobile_batch_id(self.checksum, 1, 1, "2.0")
        )

    def test_namespace_isolation(self):
        args = (self.checksum, 1)

        self.assertNotEqual(
            mobile_occurrence_key(*args),
            pos_occurrence_key(*args)
        )

        self.assertNotEqual(
            mobile_occurrence_key(*args),
            web_occurrence_key(*args)
        )

        args = (self.checksum, 1, 1, "1.0")

        self.assertNotEqual(
            mobile_batch_id(*args),
            pos_batch_id(*args)
        )

        self.assertNotEqual(
            mobile_batch_id(*args),
            web_batch_id(*args)
        )

    def test_invalid_lineage_inputs(self):
        with self.assertRaises(ValueError):
            mobile_occurrence_key("invalid", 1)

        with self.assertRaises(ValueError):
            mobile_occurrence_key(self.checksum, 0)

        with self.assertRaises(ValueError):
            mobile_business_key("")

        with self.assertRaises(ValueError):
            mobile_batch_id(self.checksum, 2, 1, "1.0")

        with self.assertRaises(ValueError):
            mobile_batch_id(self.checksum, 1, 1, "invalid")

    def test_decimal_parsing(self):
        row, errors = parse_mobile_line(self.original)

        self.assertFalse(errors)
        self.assertIsInstance(row["price"], Decimal)
        self.assertEqual(row["price"], Decimal("125.50"))

    def test_invalid_json(self):
        for original in ('{"id":', '', '{invalid}'):
            with self.subTest(original=original):
                row, errors = parse_mobile_line(original)

                self.assertIsNone(row)
                self.assertEqual(errors, ["INVALID_JSON"])

    def test_duplicate_attributes(self):
        row, errors = parse_mobile_line(
            '{"id":1,"id":2}'
        )

        self.assertIsNone(row)
        self.assertEqual(
            errors, ["DUPLICATE_JSON_ATTRIBUTE"]
        )

    def test_invalid_constants(self):
        for value in ("NaN", "Infinity", "-Infinity"):
            with self.subTest(value=value):
                row, errors = parse_mobile_line(
                    '{"price":' + value + '}'
                )

                self.assertIsNone(row)
                self.assertEqual(
                    errors, ["INVALID_JSON_CONSTANT"]
                )

    def test_invalid_schema(self):
        for original in ("[]", "null", "123", "{}"):
            accepted, rejected = route_mobile_batch(
                [self.record(original)]
            )

            self.assertFalse(accepted)
            self.assertIn(
                "INVALID_SCHEMA", rejected[0]["errors"]
            )

    def test_raw_serialization(self):
        accepted, rejected = route_mobile_batch(
            [self.record(self.original)]
        )

        self.assertEqual(len(accepted), 1)
        self.assertFalse(rejected)

        row = serialize_accepted(
            accepted[0], self.batch_id
        )

        self.assertEqual(tuple(row), RAW_FIELDS)
        self.assertEqual(row["source_system"], "mobile")
        self.assertEqual(row["is_synthetic"], "true")
        self.assertEqual(row["price"], "125.50")
        self.assertEqual(row["batch_id"], self.batch_id)
        self.assertTrue(row["business_key"])

    def test_null_preservation(self):
        accepted, _ = route_mobile_batch(
            [self.record(self.original)]
        )

        row = serialize_accepted(
            accepted[0], self.batch_id
        )

        self.assertEqual(row["email"], NULL_TOKEN)

    def test_quarantine_serialization(self):
        original = '{"event_id":'

        accepted, rejected = route_mobile_batch(
            [self.record(original)]
        )

        self.assertFalse(accepted)

        row = serialize_rejected(
            rejected[0], self.batch_id
        )

        self.assertEqual(tuple(row), QUARANTINE_FIELDS)
        self.assertEqual(row["original_line"], original)
        self.assertIn(
            "INVALID_JSON", json.loads(row["errors"])
        )

    def test_contract_violation(self):
        original = self.original.replace(
            '"price":125.50', '"price":-1'
        )

        accepted, rejected = route_mobile_batch(
            [self.record(original)]
        )

        self.assertFalse(accepted)
        self.assertIn(
            "INVALID_PRICE", rejected[0]["errors"]
        )

    def test_rejected_raw_serialization(self):
        _, rejected = route_mobile_batch(
            [self.record("{}")]
        )

        with self.assertRaises(ValueError):
            serialize_accepted(
                rejected[0], self.batch_id
            )


if __name__ == "__main__":
    unittest.main()
