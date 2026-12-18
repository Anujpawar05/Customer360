# Customer360 - Warehouse Ingestion Integration

## 1. Objective

Implement manifest-driven, deterministic and auditable loading
from published source objects into Snowflake raw tables.

The current implementation supports local validation and
dry-run planning without cloud expenditure.

## 2. Architecture

Published source objects
  -> Manifest discovery
  -> Manifest and object integrity validation
  -> Deterministic loading planner
  -> Warehouse replay decision
  -> Transactional loading controller
  -> Snowflake raw tables
  -> Durable ingestion audit

## 3. Snowflake Infrastructure

Database: CUSTOMER360

Schemas:
- RAW
- STAGING
- INTEGRATION
- CORE
- MARTS
- AUDIT

Warehouse: C360_WH
Storage integration: C360_S3_INT

## 4. Implementation Files

| File | Responsibility |
|---|---|
| 08_raw_tables.sql | Four raw ingestion tables |
| 09_file_formats.sql | Source-compatible CSV formats |
| 10_external_stages.sql | Source-specific external stages |
| 11_copy_into.sql | Explicit loading mappings |
| 12_ingestion_audit.sql | Durable ingestion batch audit table |
| 13_downstream_batch_audit.sql | Downstream transformation batch audit table |
| warehouse_manifest.py | Manifest and object validation |
| warehouse_planner.py | Deterministic loading plans |
| warehouse_replay.py | Replay and conflict decisions |
| warehouse_loader.py | Transaction-aware loading controller |
| local_validation.py | Airflow dry-run planning and offline dbt parse gate |

## 5. Raw Table Mapping

| Source | Target table | Source fields | Target columns |
|---|---|---:|---:|
| Web | RAW_WEB_EVENTS | 18 | 21 |
| CRM | RAW_CRM_CUSTOMERS | 15 | 18 |
| POS | RAW_POS_TRANSACTIONS | 19 | 22 |
| Mobile | RAW_MOBILE_EVENTS | 19 | 14 |

Mobile source attributes are reconstructed into a normalized
VARIANT payload. Original JSONL source files remain preserved.

## 6. File Formats

FF_WEB_CSV preserves empty fields and literal source values.

FF_SYNTHETIC_CSV interprets the reserved NULL token for CRM,
POS and mobile records.

Both formats support GZIP compression, UTF-8 encoding,
CSV quotation and explicit header handling.

## 7. Manifest Validation

The validator checks:

- Source system and contract version.
- Manifest path and batch identity.
- File-based deterministic batch identity.
- Input, accepted and rejected record reconciliation.
- Expected object paths.
- Object existence and size.
- SHA-256 object checksums.
- Physical CSV record counts.
- CSV column consistency.
- CRM source archive object integrity.

## 8. Loading Strategy

Each loading plan references one manifest-selected raw object.

COPY statements use:

- ON_ERROR = ABORT_STATEMENT
- FORCE = FALSE
- PURGE = FALSE
- LOAD_UNCERTAIN_FILES = FALSE

Empty accepted batches are represented as SKIP_EMPTY.

The planner does not establish a warehouse connection.

## 9. Durable Batch Auditing

Audit table:

CUSTOMER360.AUDIT.INGESTION_BATCH_AUDIT

Audit records retain batch identity, contract version, target
table, object checksum, object size, expected record count,
loaded record count, rejected record count, completion status
and COPY query identifier.

The ingestion role receives SELECT and INSERT privileges.

## 10. Replay Decisions

| Decision | Meaning |
|---|---|
| COPY | New nonempty batch |
| SKIP_EMPTY | New empty accepted batch |
| SKIP_LOADED | Previously reconciled batch |
| BLOCK_CONFLICT | Conflicting batch metadata |
| BLOCK_RECONCILIATION | Warehouse or audit mismatch |
| BLOCK_UNAUDITED | Existing records without audit |
| BLOCK_DUPLICATE_AUDIT | Multiple matching audit records |

## 11. Transactional Loading

The loading controller is designed to:

1. Begin a transaction.
2. Inspect existing audit records and warehouse counts.
3. Evaluate replay decisions.
4. Execute the selected COPY statement if required.
5. Reconcile warehouse record counts.
6. Insert and verify the completed audit record.
7. Commit successful work or roll back failures.

Transaction behaviour has been tested using mock connections.
Actual Snowflake transactional behaviour remains unverified.

Externally enforced single-writer execution is required.

## 12. Verified Permanent Publication Counts

| Source | Batches | Accepted records | Rejected records |
|---|---:|---:|---:|
| Web | 1 | 10,000 | 0 |
| CRM | 2 | 200,000 | 0 |
| POS | 5 | 500,000 | 0 |
| Mobile | 10 | 1,000,000 | 0 |
| Total | 18 | 1,710,000 | 0 |

Permanent baseline records: 1,610,000.
CRM incremental publication records: 100,000.

These counts represent published records, not unique customers.

Web benchmarking previously reached 10,000,000 records.
Benchmark records are not included in permanent publication
counts.

## 13. Verified Local Integration Results

| Metric | Result |
|---|---:|
| Validated manifests | 18 |
| Validated data objects | 38 |
| Generated COPY statements | 18 |
| Expected warehouse records | 1,710,000 |
| New batch decisions | 18 |
| Replay skip decisions | 18 |
| Blocked checksum conflicts | 18 |
| Blocked reconciliation mismatches | 18 |
| Blocked unaudited batches | 18 |
| Replay decision checks | 90 |
| Protected staging files | 59 |
| Modified staging files | 0 |
| Warehouse connections during dry run | 0 |
| Cloud SQL executions | 0 |

Verified loading plan SHA-256:

3dc55277f9d85b880d1737bdfd8cf4c683167f9150984d5ac49446d3573e3880

## 14. Automated Testing

| Test category | Count |
|---|---:|
| Web and CRM | 62 |
| POS | 30 |
| Mobile | 36 |
| Warehouse loader | 8 |
| Warehouse replay | 12 |
| Warehouse planner | 8 |
| Warehouse manifest | 15 |
| Total | 171 |

Regression suite completion confirmed by the developer.

## 15. Security and Cost Controls

- No embedded cloud credentials.
- No cloud resources provisioned.
- No source datasets uploaded.
- Manifest-selected object loading.
- Source data and generated staging excluded from Git.
- Existing infrastructure access controls preserved.
- Cloud expenditure: INR 0.

## 16. Known Limitations

- Snowflake SQL compilation and live runtime execution (`COPY INTO`, `MERGE`, `VARIANT` parsing, audit atomicity) are deferred pending authorized cloud access.
- Concurrent loading prevention requires orchestration serialization controls.
- Ambiguous commit recovery remains unimplemented.
- Remote S3 object integrity verification remains deferred (`INR 0` cloud budget).
- Warehouse reconciliation checks counts, not full content equality.
- CRM watermark semantics and archive receipt validation remain outside the shared warehouse manifest validator.
- Expired native load metadata requires a controlled recovery policy.
- S3 deployment, Snowflake IAM trust configuration, and production SQL deployment remain deferred.

## 17. Implementation Status

- **Locally verified implementation**: Manifest containment/integrity validation (`warehouse_manifest.py`, hardened in Step 10.6.4 and optimized in Step 10.5.4), deterministic load planning (`18` manifests, `38` objects, `1,710,000` accepted records), mock-tested replay/loader logic, and Airflow `3.4.1` `LOCAL_DRY_RUN` orchestration (`validate_staged_batches`, plan SHA-256 `b60bfe0618fecea2b48c627330277ec7b8f0be81d6e064c058c592fab62e6aa1` at pinned cutoff `2026-12-17T15:24:57.387293Z`) are complete locally. *(Historical Phase 05 checkpoint prior to pinned cutoff and orchestration wrapper: `171` Python tests and plan SHA-256 `3dc55277f9d85b880d1737bdfd8cf4c683167f9150984d5ac49446d3573e3880`.)*
- **Synthetic demonstrations**: Committed staging consists of `10,000` real REES46 web events plus `1,700,000` synthetic CRM/POS/mobile records (`1,710,000` total across `59` protected local staging files).
- **Cloud-deferred execution & V2 streaming**: Cloud AWS S3 uploads, Snowflake warehouse loading (`0` statements executed), live production scheduling, and V2 streaming ingestion remain deferred (`INR 0`).
