import csv
import gzip
import json
import re
from pathlib import Path

from src.ingestion.config import STAGING_DIR, CONTRACT_VERSION
from src.utils.storage import fingerprint
from src.utils.lineage import (
    web_batch_id,
    pos_batch_id,
    mobile_batch_id
)

SOURCES = ("web", "crm", "pos", "mobile")

CHECKSUM_PATTERN = re.compile(r"[0-9a-f]{64}")

BATCH_FUNCTIONS = {
    "web": web_batch_id,
    "pos": pos_batch_id,
    "mobile": mobile_batch_id
}

RAW_WIDTHS = {
    "web": 18,
    "crm": 15,
    "pos": 19,
    "mobile": 19
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def valid_checksum(value):
    return (
        isinstance(value, str)
        and CHECKSUM_PATTERN.fullmatch(value) is not None
    )


def validate_object(root, metadata, expected_key,
                    expected_count, expected_width=None):

    require(
        metadata["object_key"] == expected_key,
        f"Unexpected object key: {expected_key}"
    )

    require(
        metadata["filename"] == "records.csv.gz",
        "Invalid object filename"
    )

    require(
        type(metadata["record_count"]) is int
        and metadata["record_count"] == expected_count,
        f"Object count mismatch: {expected_key}"
    )

    require(
        valid_checksum(metadata["sha256"]),
        f"Invalid object checksum: {expected_key}"
    )

    path = root / expected_key

    require(
        path.is_file() and path.resolve().is_relative_to(root.resolve()),
        f"Missing or unsafe object: {expected_key}"
    )

    require(
        type(metadata["size_bytes"]) is int
        and metadata["size_bytes"] > 0
        and path.stat().st_size == metadata["size_bytes"],
        f"Object size mismatch: {expected_key}"
    )

    require(
        fingerprint(path) == metadata["sha256"],
        f"Object checksum mismatch: {expected_key}"
    )

    with gzip.open(
        path, "rt", encoding="utf-8", newline=""
    ) as file:

        reader = csv.reader(file, strict=True)
        header = next(reader, None)

        if not header:
            raise ValueError(f"Missing CSV header: {expected_key}")

        header_width = len(header)

        if expected_width is not None and header_width != expected_width:
            raise ValueError(f"Header width mismatch: {expected_key}")

        count = 0

        for row in reader:
            if len(row) != header_width:
                raise ValueError(f"Invalid CSV record width: {expected_key}")

            count += 1

    require(
        count == expected_count,
        f"Physical record count mismatch: {expected_key}"
    )


def validate_manifest(path, root=STAGING_DIR):
    resolved_root = Path(root).resolve()
    resolved_path = Path(path).resolve()

    require(
        resolved_path != resolved_root
        and resolved_path.is_relative_to(resolved_root),
        "Manifest path mismatch"
    )

    manifest = json.loads(
        resolved_path.read_text(encoding="utf-8")
    )

    source = manifest["source_system"]
    batch_id = manifest["batch_id"]

    require(source in SOURCES, "Invalid source system")
    require(valid_checksum(batch_id), "Invalid batch ID")

    require(
        resolved_path == (
            resolved_root / "manifests" / source / f"{batch_id}.json"
        ).resolve(),
        "Manifest path mismatch"
    )

    require(
        manifest["contract_version"] == CONTRACT_VERSION,
        "Unsupported contract version"
    )

    for field in (
        "input_count", "accepted_count", "rejected_count"
    ):
        require(
            type(manifest[field]) is int
            and manifest[field] >= 0,
            f"Invalid count: {field}"
        )

    require(
        manifest["input_count"] == (
            manifest["accepted_count"]
            + manifest["rejected_count"]
        ),
        "Manifest reconciliation failed"
    )

    if source in BATCH_FUNCTIONS:

        require(
            manifest["manifest_version"] == 1,
            "Unsupported manifest version"
        )

        checksum = manifest["source_file_sha256"]
        start = manifest["start_ordinal"]
        end = manifest["end_ordinal"]

        expected_id = BATCH_FUNCTIONS[source](
            checksum,
            start,
            end,
            manifest["contract_version"]
        )

        require(
            batch_id == expected_id,
            "Deterministic batch identity mismatch"
        )

        require(
            end - start + 1 == manifest["input_count"],
            "Source ordinal interval mismatch"
        )

    else:
        for field in (
            "cutoff",
            "previous_watermark",
            "candidate_watermark"
        ):
            require(
                field in manifest,
                f"Missing CRM manifest field: {field}"
            )

    objects = manifest["objects"]

    expected_objects = {"raw", "quarantine"}

    if source == "crm":
        expected_objects.add("archive")

    require(
        set(objects) == expected_objects,
        "Unexpected manifest object structure"
    )

    validate_object(
        root,
        objects["raw"],
        f"raw/{source}/{batch_id}/records.csv.gz",
        manifest["accepted_count"],
        RAW_WIDTHS[source]
    )

    validate_object(
        root,
        objects["quarantine"],
        f"quarantine/{source}/{batch_id}/records.csv.gz",
        manifest["rejected_count"]
    )

    if source == "crm":
        archive = objects["archive"]

        for field in (
            "source_system", "batch_id", "contract_version"
        ):
            require(
                archive[field] == manifest[field],
                f"CRM archive metadata mismatch: {field}"
            )

        validate_object(
            root,
            archive,
            f"source_archive/crm/{batch_id}/records.csv.gz",
            manifest["input_count"]
        )

    return manifest


def discover_manifests(root=STAGING_DIR):
    root = Path(root)

    for source in SOURCES:
        directory = root / "manifests" / source
        paths = sorted(directory.glob("*.json"))

        require(paths, f"No manifests found: {source}")

        for path in paths:
            yield validate_manifest(path, root)
