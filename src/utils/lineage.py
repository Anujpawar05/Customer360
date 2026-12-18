import hashlib
import json
import re
from datetime import datetime, timezone


SHA256_PATTERN = re.compile(r"[0-9a-f]{64}")
CONTRACT_VERSION_PATTERN = re.compile(r"\d+\.\d+")


def make_web_occurrence_key(file_sha256: str):
    """Build an independent occurrence-key function bound to one validated source SHA-256."""
    if not SHA256_PATTERN.fullmatch(file_sha256):
        raise ValueError("Invalid source SHA-256")

    # Pre-hash the 69-byte prefix (> 64-byte SHA-256 block) once per source or batch.
    base_copy = hashlib.sha256(
        f"web:{file_sha256}:".encode("ascii")
    ).copy

    def compute(ordinal: int) -> str:
        if type(ordinal) is not int or ordinal < 1:
            raise ValueError("Invalid record ordinal")

        digest = base_copy()
        digest.update(b"%d" % ordinal)
        return digest.hexdigest()

    return compute


def web_occurrence_key(file_sha256: str, ordinal: int) -> str:
    if not SHA256_PATTERN.fullmatch(file_sha256):
        raise ValueError("Invalid source SHA-256")

    if type(ordinal) is not int or ordinal < 1:
        raise ValueError("Invalid record ordinal")

    locator = f"web:{file_sha256}:{ordinal}"

    return hashlib.sha256(locator.encode("utf-8")).hexdigest()
def web_batch_id(
    file_sha256: str,
    start_ordinal: int,
    end_ordinal: int,
    contract_version: str
) -> str:

    if not SHA256_PATTERN.fullmatch(file_sha256):
        raise ValueError("Invalid source SHA-256")

    if (
        type(start_ordinal) is not int
        or type(end_ordinal) is not int
        or not 1 <= start_ordinal <= end_ordinal
    ):
        raise ValueError("Invalid batch interval")

    if not CONTRACT_VERSION_PATTERN.fullmatch(contract_version):
        raise ValueError("Invalid contract version")

    locator = (
        f"batch:web:{file_sha256}:"
        f"{start_ordinal}:{end_ordinal}:{contract_version}"
    )

    return hashlib.sha256(locator.encode("utf-8")).hexdigest()


def crm_version_key(
    crm_customer_id: str,
    updated_at: datetime
) -> str:

    if not isinstance(crm_customer_id, str) or not crm_customer_id.strip():
        raise ValueError("Invalid CRM customer ID")

    if not isinstance(updated_at, datetime) or updated_at.utcoffset() is None:
        raise ValueError("CRM updated_at must be timezone-aware")

    timestamp = updated_at.astimezone(
        timezone.utc
    ).isoformat(timespec="microseconds")

    locator = json.dumps(
        ["crm", crm_customer_id, timestamp],
        separators=(",", ":"),
        ensure_ascii=True
    )

    return hashlib.sha256(
        locator.encode("utf-8")
    ).hexdigest()


def crm_batch_id(
    previous_watermark,
    cutoff: datetime,
    contract_version: str
) -> str:

    def canonical_timestamp(value):
        if not isinstance(value, datetime) or value.utcoffset() is None:
            raise ValueError("Timezone-aware timestamp required")

        return value.astimezone(
            timezone.utc
        ).isoformat(timespec="microseconds")

    cutoff_text = canonical_timestamp(cutoff)

    if not isinstance(contract_version, str) or not contract_version.strip():
        raise ValueError("Invalid contract version")

    watermark = None

    if previous_watermark is not None:
        updated_at, customer_id = previous_watermark
        timestamp = canonical_timestamp(updated_at)

        if updated_at > cutoff:
            raise ValueError("Watermark exceeds cutoff")

        if not isinstance(customer_id, str) or not customer_id.strip():
            raise ValueError("Invalid customer ID")

        watermark = [timestamp, customer_id]

    payload = json.dumps(
        [
            "crm",
            "extraction_window",
            watermark,
            cutoff_text,
            86400,
            contract_version
        ],
        separators=(",", ":"),
        ensure_ascii=True
    )

    return hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()


def pos_occurrence_key(file_sha256: str, ordinal: int) -> str:
    if not SHA256_PATTERN.fullmatch(file_sha256):
        raise ValueError("Invalid source SHA-256")

    if type(ordinal) is not int or ordinal < 1:
        raise ValueError("Invalid record ordinal")

    locator = f"pos:{file_sha256}:{ordinal}"

    return hashlib.sha256(locator.encode("utf-8")).hexdigest()


def pos_business_key(transaction_id: str, line_id: str) -> str:
    for value in (transaction_id, line_id):
        if not isinstance(value, str) or not value.strip():
            raise ValueError("Invalid POS business key")

    locator = json.dumps(
        ["pos", transaction_id, line_id],
        separators=(",", ":"),
        ensure_ascii=True
    )

    return hashlib.sha256(locator.encode("utf-8")).hexdigest()


def pos_batch_id(
    file_sha256: str,
    start_ordinal: int,
    end_ordinal: int,
    contract_version: str
) -> str:

    if not SHA256_PATTERN.fullmatch(file_sha256):
        raise ValueError("Invalid source SHA-256")

    if (
        type(start_ordinal) is not int
        or type(end_ordinal) is not int
        or not 1 <= start_ordinal <= end_ordinal
    ):
        raise ValueError("Invalid batch interval")

    if not CONTRACT_VERSION_PATTERN.fullmatch(contract_version):
        raise ValueError("Invalid contract version")

    locator = (
        f"batch:pos:{file_sha256}:"
        f"{start_ordinal}:{end_ordinal}:{contract_version}"
    )

    return hashlib.sha256(locator.encode("utf-8")).hexdigest()


def pos_batch_id(
    file_sha256: str,
    start_ordinal: int,
    end_ordinal: int,
    contract_version: str
) -> str:

    if not SHA256_PATTERN.fullmatch(file_sha256):
        raise ValueError("Invalid source SHA-256")

    if (
        type(start_ordinal) is not int
        or type(end_ordinal) is not int
        or not 1 <= start_ordinal <= end_ordinal
    ):
        raise ValueError("Invalid batch interval")

    if not CONTRACT_VERSION_PATTERN.fullmatch(contract_version):
        raise ValueError("Invalid contract version")

    locator = (
        f"batch:pos:{file_sha256}:"
        f"{start_ordinal}:{end_ordinal}:{contract_version}"
    )

    return hashlib.sha256(locator.encode("utf-8")).hexdigest()


def mobile_occurrence_key(file_sha256: str, ordinal: int) -> str:
    if not SHA256_PATTERN.fullmatch(file_sha256):
        raise ValueError("Invalid source SHA-256")

    if type(ordinal) is not int or ordinal < 1:
        raise ValueError("Invalid record ordinal")

    locator = f"mobile:{file_sha256}:{ordinal}"

    return hashlib.sha256(locator.encode("utf-8")).hexdigest()


def mobile_business_key(event_id: str) -> str:
    if not isinstance(event_id, str) or not event_id.strip():
        raise ValueError("Invalid mobile event ID")

    locator = json.dumps(
        ["mobile", event_id],
        separators=(",", ":"),
        ensure_ascii=True
    )

    return hashlib.sha256(locator.encode("utf-8")).hexdigest()


def mobile_batch_id(
    file_sha256: str,
    start_ordinal: int,
    end_ordinal: int,
    contract_version: str
) -> str:

    if not SHA256_PATTERN.fullmatch(file_sha256):
        raise ValueError("Invalid source SHA-256")

    if (
        type(start_ordinal) is not int
        or type(end_ordinal) is not int
        or not 1 <= start_ordinal <= end_ordinal
    ):
        raise ValueError("Invalid batch interval")

    if not CONTRACT_VERSION_PATTERN.fullmatch(contract_version):
        raise ValueError("Invalid contract version")

    locator = (
        f"batch:mobile:{file_sha256}:"
        f"{start_ordinal}:{end_ordinal}:{contract_version}"
    )

    return hashlib.sha256(locator.encode("utf-8")).hexdigest()
