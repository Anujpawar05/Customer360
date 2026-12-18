import json
from pathlib import Path
from tempfile import TemporaryDirectory

from src.ingestion.config import STAGING_DIR, CONTRACT_VERSION
from src.ingestion.web_router import route_web_batch
from src.ingestion.web_serializer import (
    RAW_FIELDS,
    QUARANTINE_FIELDS,
    serialize_accepted_row,
    serialize_rejected_row
)
from src.ingestion.web_manifest import build_web_manifest
from src.utils.lineage import make_web_occurrence_key, web_batch_id
from src.utils.storage import (
    write_gzip_csv_rows,
    fingerprint,
    verify_object,
    publish_object
)


def publish_web_batch(batch, root=STAGING_DIR):
    if not batch:
        raise ValueError("Empty batch")

    checksum = batch[0]["source_file_sha256"]
    start = batch[0]["source_record_ordinal"]
    end = start + len(batch) - 1
    expected_occurrence_key = None

    for ordinal, record in enumerate(batch, start):
        if (
            record["source_file_sha256"] != checksum
            or record["source_record_ordinal"] != ordinal
        ):
            raise ValueError("Invalid batch lineage")

        key = record["source_occurrence_key"]
        if expected_occurrence_key is None:
            expected_occurrence_key = make_web_occurrence_key(checksum)

        if key != expected_occurrence_key(ordinal):
            raise ValueError("Invalid batch lineage")

    batch_id = web_batch_id(
        checksum, start, end, CONTRACT_VERSION
    )

    accepted, rejected = route_web_batch(batch)

    root = Path(root)
    root.mkdir(parents=True, exist_ok=True)

    with TemporaryDirectory(dir=root) as directory:
        temp = Path(directory)

        raw_file = temp / "raw.csv.gz"
        quarantine_file = temp / "quarantine.csv.gz"

        raw = write_gzip_csv_rows(
            raw_file,
            RAW_FIELDS,
            (serialize_accepted_row(r, batch_id) for r in accepted)
        )

        quarantine = write_gzip_csv_rows(
            quarantine_file,
            QUARANTINE_FIELDS,
            (serialize_rejected_row(r, batch_id) for r in rejected)
        )

        raw["filename"] = "records.csv.gz"
        quarantine["filename"] = "records.csv.gz"

        manifest = build_web_manifest(
            checksum, start, end, raw, quarantine
        )

        manifest_file = temp / "manifest.json"
        manifest_file.write_text(
            json.dumps(manifest, indent=2),
            encoding="utf-8"
        )

        destination = root / "manifests" / "web" / f"{batch_id}.json"

        objects = [
            (raw_file, root / manifest["objects"]["raw"]["object_key"]),
            (quarantine_file, root / manifest["objects"]["quarantine"]["object_key"])
        ]

        if destination.exists():
            verify_object(manifest_file, destination)

            for source, target in objects:
                verify_object(source, target)
        else:
            for source, target in objects:
                publish_object(source, target)

            publish_object(manifest_file, destination)

    return manifest