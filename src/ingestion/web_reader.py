import csv
import hashlib
import json
from itertools import islice

from src.ingestion.config import (
    WEB_SOURCE, SOURCE_MANIFEST, BATCH_SIZE
)
from src.utils.lineage import make_web_occurrence_key

EXPECTED_HEADER = [
    "event_time",
    "event_type",
    "product_id",
    "category_id",
    "category_code",
    "brand",
    "price",
    "user_id",
    "user_session"
]


def verify_source():
    manifest = json.loads(
        SOURCE_MANIFEST.read_text(encoding="utf-8")
    )

    source = next(
        item for item in manifest["files"]
        if item["filename"] == WEB_SOURCE.name
    )

    before = WEB_SOURCE.stat()

    if before.st_size != source["size_bytes"]:
        raise ValueError("Source file size mismatch")

    digest = hashlib.sha256()

    with WEB_SOURCE.open("rb") as file:
        for chunk in iter(
            lambda: file.read(8 * 1024 * 1024), b""
        ):
            digest.update(chunk)

    after = WEB_SOURCE.stat()

    if before.st_mtime_ns != after.st_mtime_ns or (
        before.st_size != after.st_size
    ):
        raise ValueError("Source changed during verification")

    if digest.hexdigest() != source["sha256"]:
        raise ValueError("Source checksum mismatch")

    return digest.hexdigest()


def read_web_batches(limit, batch_size=BATCH_SIZE):
    if limit < 1 or batch_size < 1:
        raise ValueError("Invalid extraction limits")

    checksum = verify_source()

    with WEB_SOURCE.open(
        encoding="utf-8", newline=""
    ) as file:

        reader = csv.reader(file, strict=True)

        if next(reader, None) != EXPECTED_HEADER:
            raise ValueError("Unexpected web source header")

        occurrence_key = make_web_occurrence_key(checksum)
        batch = []

        for ordinal, row in enumerate(
            islice(reader, limit), start=1
        ):
            batch.append({
                "source_file_sha256": checksum,
                "source_record_ordinal": ordinal,
                "source_occurrence_key": occurrence_key(ordinal),
                "values": row
            })

            if len(batch) == batch_size:
                yield batch
                batch = []

        if batch:
            yield batch
            