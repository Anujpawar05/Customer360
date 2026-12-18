import re
import unittest
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation

from src.validation.web_contract import MAX_ID, validate_web_row


def _baseline_validate_web_row(values):
    """Exact pre-optimization inline-regex contract validator for equivalence checks."""
    errors = []
    warnings = []
    if len(values) != 9:
        return ["INVALID_COLUMN_COUNT"], warnings
    (
        event_time, event_type, product_id,
        category_id, category_code, brand,
        price, user_id, user_session
    ) = values
    try:
        normalized = event_time
        if normalized.endswith(" UTC"):
            normalized = normalized.removesuffix(" UTC") + "+00:00"
        timestamp = datetime.fromisoformat(normalized)
        if (
            timestamp.utcoffset() != timedelta(0)
            or timestamp.year != 2019
            or timestamp.month != 10
            or re.search(r"\.\d{7,}", event_time)
        ):
            errors.append("INVALID_TIMESTAMP")
    except ValueError:
        errors.append("INVALID_TIMESTAMP")
    if event_type not in {"view", "cart", "purchase"}:
        errors.append("INVALID_EVENT_TYPE")
    for name, value in [
        ("PRODUCT_ID", product_id),
        ("CATEGORY_ID", category_id),
        ("USER_ID", user_id)
    ]:
        if not re.fullmatch(r"[0-9]{1,19}", value):
            errors.append(f"INVALID_{name}")
        elif not 1 <= int(value) <= MAX_ID:
            errors.append(f"INVALID_{name}")
    try:
        amount = Decimal(price)
        if not amount.is_finite():
            errors.append("INVALID_PRICE")
        elif (
            amount < 0
            or amount > Decimal("9999999999999999.99")
            or amount.as_tuple().exponent < -2
        ):
            errors.append("INVALID_PRICE")
        elif amount == 0:
            warnings.append("ZERO_PRICE")
    except InvalidOperation:
        errors.append("INVALID_PRICE")
    if not category_code.strip():
        warnings.append("MISSING_CATEGORY_CODE")
    if not brand.strip():
        warnings.append("MISSING_BRAND")
    session_re = (
        r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-"
        r"[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
        r"[0-9a-fA-F]{12}"
    )
    if not user_session.strip():
        warnings.append("MISSING_SESSION")
    elif not re.fullmatch(session_re, user_session):
        errors.append("INVALID_SESSION")
    return errors, warnings


class TestWebContract(unittest.TestCase):

    def setUp(self):
        self.row = [
            "2019-10-01 12:00:00 UTC",
            "view",
            "1000978",
            "2053013552226107603",
            "electronics.smartphone",
            "test_brand",
            "199.99",
            "33869381",
            "12345678-1234-1234-1234-123456789abc"
        ]

    def test_valid_record(self):
        self.assertEqual(validate_web_row(self.row), ([], []))

    def test_iso_timestamp(self):
        self.row[0] = "2019-10-01T12:00:00+00:00"
        self.assertEqual(validate_web_row(self.row), ([], []))

    def test_invalid_column_count(self):
        errors, _ = validate_web_row(self.row[:-1])
        self.assertIn("INVALID_COLUMN_COUNT", errors)

    def test_invalid_fields(self):
        cases = [
            (0, "invalid", "INVALID_TIMESTAMP"),
            (0, "2019-11-01T12:00:00+00:00", "INVALID_TIMESTAMP"),
            (0, "2019-10-01T12:00:00+05:30", "INVALID_TIMESTAMP"),
            (0, "2019-10-01T12:00:00.1234567+00:00", "INVALID_TIMESTAMP"),
            (1, "unknown", "INVALID_EVENT_TYPE"),
            (2, "-1", "INVALID_PRODUCT_ID"),
            (3, "", "INVALID_CATEGORY_ID"),
            (7, str(2**63), "INVALID_USER_ID"),
            (6, "-10.00", "INVALID_PRICE"),
            (6, "NaN", "INVALID_PRICE"),
            (6, "10.123", "INVALID_PRICE"),
            (8, "invalid-session", "INVALID_SESSION")
        ]

        for index, value, expected in cases:
            with self.subTest(value=value):
                row = self.row.copy()
                row[index] = value
                errors, _ = validate_web_row(row)
                self.assertIn(expected, errors)

    def test_nullable_attributes(self):
        self.row[4] = ""
        self.row[5] = ""
        self.row[8] = ""

        errors, warnings = validate_web_row(self.row)

        self.assertEqual(errors, [])
        self.assertEqual(set(warnings), {
            "MISSING_CATEGORY_CODE",
            "MISSING_BRAND",
            "MISSING_SESSION"
        })

    def test_zero_price(self):
        self.row[6] = "0.00"
        errors, warnings = validate_web_row(self.row)

        self.assertEqual(errors, [])
        self.assertIn("ZERO_PRICE", warnings)

    def test_identifier_timestamp_unicode_and_whitespace_boundaries(self):
        max_row = self.row.copy()
        max_row[0] = "2019-10-31 23:59:59.999999 UTC"
        max_row[2] = "00001"
        max_row[3] = str(MAX_ID)
        max_row[4] = "electronics.café"
        max_row[5] = "marque_ü"
        max_row[7] = "1"
        max_row[8] = "12345678-1234-1234-1234-123456789ABC"
        self.assertEqual(validate_web_row(max_row), ([], []))

        edge_cases = [
            (0, "2019-10-01 12:00:00", "INVALID_TIMESTAMP"),
            (0, "2019-10-01 12:00:00.1234567 UTC", "INVALID_TIMESTAMP"),
            (0, "2019-10-01 12:00:00.\u0661\u0662\u0663\u0664\u0665\u0666\u0667 UTC", "INVALID_TIMESTAMP"),
            (0, "2019-10-01 12:00:00 UTC\n", "INVALID_TIMESTAMP"),
            (2, "0", "INVALID_PRODUCT_ID"),
            (2, "0" * 19 + "1", "INVALID_PRODUCT_ID"),
            (2, "\u0661\u0662\u0663", "INVALID_PRODUCT_ID"),
            (3, " 123", "INVALID_CATEGORY_ID"),
            (7, "123\n", "INVALID_USER_ID"),
            (7, str(MAX_ID + 1), "INVALID_USER_ID"),
            (8, "12345678-1234-1234-1234-123456789abc\n", "INVALID_SESSION"),
            (8, " 12345678-1234-1234-1234-123456789abc", "INVALID_SESSION"),
        ]
        for index, value, expected in edge_cases:
            with self.subTest(index=index, value=value):
                candidate = self.row.copy()
                candidate[index] = value
                errors, warnings = validate_web_row(candidate)
                self.assertIn(expected, errors)
                self.assertEqual((errors, warnings), _baseline_validate_web_row(candidate))

        whitespace_row = self.row.copy()
        whitespace_row[4] = " \t "
        whitespace_row[5] = "\u00a0"
        whitespace_row[8] = "   "
        self.assertEqual(
            validate_web_row(whitespace_row),
            _baseline_validate_web_row(whitespace_row),
        )


if __name__ == "__main__":
    unittest.main()