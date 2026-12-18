import re
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation

MAX_ID = 2**63 - 1
MAX_PRICE = Decimal("9999999999999999.99")

SESSION_PATTERN = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-"
    r"[0-9a-fA-F]{12}"
)
FRACTIONAL_SECONDS_OVERFLOW_PATTERN = re.compile(r"\.\d{7,}")
ID_PATTERN = re.compile(r"[0-9]{1,19}")


def validate_web_row(values):
    errors = []
    warnings = []

    if len(values) != 9:
        return ["INVALID_COLUMN_COUNT"], warnings

    (
        event_time, event_type, product_id,
        category_id, category_code, brand,
        price, user_id, user_session
    ) = values

    # Timestamp validation
    try:
        normalized = event_time
        if normalized.endswith(" UTC"):
            normalized = normalized.removesuffix(" UTC") + "+00:00"

        timestamp = datetime.fromisoformat(normalized)

        if (
            timestamp.utcoffset() != timedelta(0)
            or timestamp.year != 2019
            or timestamp.month != 10
            or FRACTIONAL_SECONDS_OVERFLOW_PATTERN.search(event_time)
        ):
            errors.append("INVALID_TIMESTAMP")

    except ValueError:
        errors.append("INVALID_TIMESTAMP")

    # Event type validation
    if event_type not in {"view", "cart", "purchase"}:
        errors.append("INVALID_EVENT_TYPE")

    # Identifier validation
    for name, value in [
        ("PRODUCT_ID", product_id),
        ("CATEGORY_ID", category_id),
        ("USER_ID", user_id)
    ]:
        if not ID_PATTERN.fullmatch(value):
            errors.append(f"INVALID_{name}")
        elif not 1 <= int(value) <= MAX_ID:
            errors.append(f"INVALID_{name}")

    # Price validation
    try:
        amount = Decimal(price)

        if not amount.is_finite():
            errors.append("INVALID_PRICE")
        elif (
            amount < 0
            or amount > MAX_PRICE
            or amount.as_tuple().exponent < -2
        ):
            errors.append("INVALID_PRICE")
        elif amount == 0:
            warnings.append("ZERO_PRICE")

    except InvalidOperation:
        errors.append("INVALID_PRICE")

    # Nullable attributes
    if not category_code.strip():
        warnings.append("MISSING_CATEGORY_CODE")

    if not brand.strip():
        warnings.append("MISSING_BRAND")

    if not user_session.strip():
        warnings.append("MISSING_SESSION")
    elif not SESSION_PATTERN.fullmatch(user_session):
        errors.append("INVALID_SESSION")

    return errors, warnings