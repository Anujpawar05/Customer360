import json

from src.ingestion.web_reader import EXPECTED_HEADER

METADATA_FIELDS = [
    "source_system",
    "is_synthetic",
    "contract_version",
    "batch_id",
    "source_locator",
    "source_occurrence_key",
    "source_file_sha256",
    "source_record_ordinal"
]

RAW_FIELDS = EXPECTED_HEADER + METADATA_FIELDS + ["warnings"]

QUARANTINE_FIELDS = METADATA_FIELDS + [
    "original_values", "errors", "warnings"
]


def _metadata_row(record, batch_id):
    checksum = record["source_file_sha256"]
    ordinal = record["source_record_ordinal"]
    return (
        record["source_system"],
        record["is_synthetic"],
        record["contract_version"],
        batch_id,
        f"web:{checksum}:{ordinal}",
        record["source_occurrence_key"],
        checksum,
        ordinal
    )


def get_metadata(record, batch_id):
    metadata = {
        field: record[field]
        for field in METADATA_FIELDS
        if field not in {"batch_id", "source_locator"}
    }

    metadata["batch_id"] = batch_id

    metadata["source_locator"] = (
        f"web:{record['source_file_sha256']}:"
        f"{record['source_record_ordinal']}"
    )

    return metadata


def serialize_accepted(record, batch_id):
    return {
        **dict(zip(EXPECTED_HEADER, record["values"], strict=True)),
        **get_metadata(record, batch_id),
        "warnings": json.dumps(record["warnings"])
    }


def serialize_rejected(record, batch_id):
    return {
        **get_metadata(record, batch_id),
        "original_values": json.dumps(record["values"]),
        "errors": json.dumps(record["errors"]),
        "warnings": json.dumps(record["warnings"])
    }


def serialize_accepted_row(record, batch_id):
    """Serialize an accepted web record as a list aligned with RAW_FIELDS."""
    values = record["values"]
    if type(values) is not list:
        values = list(values)
    if len(values) != len(EXPECTED_HEADER):
        raise ValueError("Web record column count does not match header")

    warnings = record["warnings"]
    warnings_json = (
        "[]"
        if type(warnings) is list and not warnings
        else json.dumps(warnings)
    )

    return [
        *values,
        *_metadata_row(record, batch_id),
        warnings_json
    ]


def serialize_rejected_row(record, batch_id):
    """Serialize a rejected web record as a list aligned with QUARANTINE_FIELDS."""
    return [
        *_metadata_row(record, batch_id),
        json.dumps(record["values"]),
        json.dumps(record["errors"]),
        json.dumps(record["warnings"])
    ]