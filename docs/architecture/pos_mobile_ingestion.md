# Customer360 - POS and Mobile Ingestion Pipelines

## 1. Objective

Implement deterministic, recoverable and auditable batch
ingestion for synthetic offline transactions and mobile events.

## 2. Source Characteristics

| Attribute | POS | Mobile |
|---|---|---|
| Source format | CSV | JSONL |
| Source records | 500,000 | 1,000,000 |
| Data classification | Synthetic | Synthetic |
| Batch size | 100,000 | 100,000 |
| Published batches | 5 | 10 |
| Contract version | 1.0 | 1.0 |

## 3. Architecture

Source file
  -> Source integrity verification
  -> Streaming batch reader
  -> Deterministic occurrence identity
  -> Contract validation and routing
  -> Raw or quarantine serialization
  -> Immutable object publication
  -> Batch manifest publication

## 4. Implementation Components

| Component | Responsibility |
|---|---|
| pos_contract.py / mobile_contract.py | Source validation |
| pos_reader.py / mobile_reader.py | Bounded batch extraction |
| pos_router.py / mobile_router.py | Acceptance and quarantine routing |
| pos_serializer.py / mobile_serializer.py | Deterministic serialization |
| pos_manifest.py / mobile_manifest.py | Batch metadata and reconciliation |
| pos_publisher.py / mobile_publisher.py | Replay-safe publication |
| pos_pipeline.py / mobile_pipeline.py | Pipeline execution |
| lineage.py | Occurrence, business and batch identities |
| storage.py | Shared storage and integrity utilities |

## 5. Source Integrity

Source files are verified against the existing source manifest
using SHA-256 checksums and file sizes before extraction.

Source files remain unchanged and outside Git tracking.

## 6. Lineage and Batch Identity

Occurrence identity incorporates the source namespace,
source file checksum and one-based record ordinal.

POS business identity incorporates transaction ID and line ID.

Mobile business identity incorporates event ID.

Batch identity incorporates source namespace, source checksum,
start ordinal, end ordinal and contract version.

All identities use SHA-256.

## 7. Data Quality Controls

POS validation includes required identifiers, positive quantity,
decimal price constraints and UTC timestamp validation.

Mobile validation includes required identifiers, supported event
types, supported devices, nullable synthetic email, decimal
price constraints and UTC timestamp validation.

Mobile parsing detects malformed JSON, duplicate attributes
and nonstandard JSON numeric constants.

Both pipelines reject reserved NULL token collisions.

Rejected records retain source lineage and validation errors.

## 8. Storage Layout

Local storage root: rees46/local_staging/

    raw/pos/<batch_id>/records.csv.gz
    quarantine/pos/<batch_id>/records.csv.gz
    manifests/pos/<batch_id>.json

    raw/mobile/<batch_id>/records.csv.gz
    quarantine/mobile/<batch_id>/records.csv.gz
    manifests/mobile/<batch_id>.json

Raw and quarantine objects are published before the manifest.

Existing objects are verified rather than overwritten.

## 9. Replay and Recovery

Both pipelines support deterministic batch replay.

Verified recovery scenarios include:

- Incomplete publication recovery.
- Corrupted object detection.
- Corrupted object overwrite prevention.
- Invalid lineage rejection.
- Empty batch rejection.
- Mixed accepted and rejected batch reconciliation.
- Original rejected record preservation.

## 10. Verified Results

Verification date: 2026-12-08.

| Metric | POS | Mobile |
|---|---:|---:|
| Input records | 500,000 | 1,000,000 |
| Accepted records | 500,000 | 1,000,000 |
| Rejected baseline records | 0 | 0 |
| Acceptance rate | 100% | 100% |
| Unique occurrence keys | 500,000 | 1,000,000 |
| Unique business keys | 500,000 | 1,000,000 |
| Published batches | 5 | 10 |
| Raw objects | 5 | 10 |
| Quarantine objects | 5 | 10 |
| Batch manifests | 5 | 10 |
| Published files | 15 | 30 |
| Full-scale replay | Passed | Passed |
| Content immutability | Passed | Passed |
| Modification timestamps | Unchanged | Unchanged |

Combined POS and mobile records: 1,500,000.
Combined published files: 45.

## 11. Observed Source Statistics

POS nullable loyalty identifiers: 99,688.

Mobile event distribution:

| Event | Count |
|---|---:|
| View | 919,797 |
| Cart | 60,136 |
| Purchase | 20,067 |

Mobile device distribution:

| Device | Count |
|---|---:|
| Android | 499,805 |
| iOS | 500,195 |

Mobile baseline nullable emails: 0.
Nullable email preservation verified with controlled fixtures.

## 12. Automated Testing

| Test category | Passed |
|---|---:|
| Existing web and CRM tests | 62 |
| POS tests | 30 |
| Mobile contract tests | 12 |
| Mobile component tests | 15 |
| Mobile publisher tests | 9 |
| Total | 128 |

All 128 tests passed in 0.500 seconds in the recorded test run.

Execution time is environment-specific.

## 13. Security and Cost Controls

- No cloud resources provisioned by these pipelines.
- Cloud expenditure remains INR 0.
- Synthetic identity attributes remain local.
- Source datasets and generated staging files excluded from Git.
- Identity evaluation truth remains separate from ingestion.
- No additional dependencies introduced.

## 14. Known Limitations

- Concurrent publication has not been verified.
- Recovery tests simulate interrupted publication.
- Negative-path regression tests for reader I/O failures, invalid UTF-8 input decoding, and partial-batch recovery were added in Step 10.2.1; malformed UTF-8 input raises decoding errors cleanly before batch emission rather than quarantining corrupted byte sequences.
- Source modification during extraction is not fully guarded.
- Cross-record quality constraints require downstream validation (implemented in dbt staging/integration tests; unexecuted in Snowflake).
- Mobile physical CSV record counts were independently verified.
- POS publication counts were verified through manifests and
  prior routing checks.
- Cross-source isolation uses file paths, sizes and timestamps
  rather than complete checksum verification.
- AWS S3, Snowflake production integration, and V2 streaming remain deferred.

## 15. Implementation Status

- **Locally verified implementation**: POS and Mobile batch ingestion (`500,000` POS lines across `5` batches; `1,000,000` Mobile events across `10` batches; `45` immutable staging files), downstream manifest planning, Airflow `3.4.1` `LOCAL_DRY_RUN` orchestration, and downstream dbt transformations (`27` models, `243` registered data tests) are implemented and verified locally. *(Historical Phase 04.4 verification on `2026-12-08`: `128/128` unit tests in `0.500 s`.)*
- **Synthetic demonstrations**: POS and Mobile datasets are synthetic local datasets (`0` rejected baseline records) and feed the offline SQLite/Power BI demonstration (`Customer360_Synthetic_Demo.pbix`).
- **Cloud-deferred execution & V2 streaming**: AWS S3 publication, Snowflake `COPY INTO` / `VARIANT` runtime checks, live dbt execution, and V2 real-time mobile event streaming remain deferred (`INR 0`).
