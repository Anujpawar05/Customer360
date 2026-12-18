# Customer360 — Omnichannel Customer Data Platform & AI Feature Pipeline

[![Customer360 CI](https://github.com/Anujpawar05/End-to-End-Omnichannel-Customer-360-Real-Time-Recommendation-Pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Anujpawar05/End-to-End-Omnichannel-Customer-360-Real-Time-Recommendation-Pipeline/actions/workflows/ci.yml)

**Customer360** is an end-to-end local V1 data engineering platform unifying batch customer activity across e-commerce web events, CRM profile history, offline point-of-sale (POS) lines, and mobile application events into a bitemporal identity bridge, an SCD Type 2 dimensional warehouse model, single-cutoff analytical/AI feature marts, and a synthetic Power BI showcase.

> **Scope & Spend Disclosure (`INR 0` Cloud Budget):** All Python ingestion engines, deterministic contracts, warehouse manifest planning, Airflow `3.4.1` `LOCAL_DRY_RUN` orchestration, `27` dbt SQL models / `243` registered data tests (verified via offline `dbt parse` and Jinja2/SQLite execution), performance benchmarks, Terraform/Snowflake DDL definitions, security auditing, and GitHub Actions CI are **implemented and verified locally**. Live AWS S3 deployment, live Snowflake execution (`COPY INTO` / `MERGE` / `dbt run` / `dbt test`), live Power BI Snowflake refresh, and V2 streaming remain **cloud-deferred**.

---

## 1. Business Problem, Objectives & Engineering Approach

Fragmented customer interactions across web clickstreams, CRM databases, store POS terminals, and mobile apps routinely break analytics and machine learning pipelines through duplicated events, inconsistent timestamps, silent identity collisions, and temporal data leakage.

Customer360 addresses these problems with four engineering principles:

1. **Deterministic & Replay-Safe Ingestion**: Separate SHA-256 `source_occurrence_key` (event-row identity) from `business_key` and `batch_id`, publishing immutable compressed `.csv.gz` objects via same-volume `os.link` before committing manifests so retries never duplicate or overwrite data.
2. **Conservative Bitemporal Identity Resolution**: Match channel identifiers strictly within verified token types (`web` `user_id`, `pos` `loyalty_id`, `mobile` `@example.invalid` email against CRM versions) across `[valid_from, valid_to)` and `[known_from, known_to)`, freezing ambiguous or conflicting claims into `CONFLICT` instead of fabricating merges.
3. **Leakage-Safe Dimensional & Feature Modeling**: Reconstruct SCD Type 2 `dim_customer` and three `CORE` facts as-of activity timestamps using a pinned `identity_knowledge_cutoff_utc`, separating real web observations from synthetic data and synthetic POS line amounts from digital event prices.
4. **Fail-Closed Verification & Zero-Spend Cloud Readiness**: Enforce `243` error-level dbt data tests, path-containment validation, Snowflake resource monitor `DO SUSPEND_IMMEDIATE` + timeouts (`1800 s` / `300 s`), S3 versioning + incomplete-multipart cleanup, and `pip-audit`-gated CI before any cloud provisioning.

---

## 2. Verified Engineering Highlights

- **42.45 million** (`42,448,764`) real historical REES46 October 2019 web events profiled (`5.67 GB`, `0` malformed row widths) locally and available for batch processing.
- **10 million** (`10,000,000`) web events benchmarked end-to-end across `100` batches with **`0` rejected records** and byte-identical gzip output parity.
- **24.88% lower `10M` benchmark wall time** (`454.60 s` → `341.49 s`) and **33.12% higher throughput** (`21,997.30` → `29,283.51` rec/s) achieved cleanly in Phase 10.5 paired comparisons (`-19.27%` median wall time across `n = 3` runs at `1M`).
- **18 validated batches & 1.71 million (`1,710,000`) accepted staged records** (`10,000` real web + `200,000` synthetic CRM + `500,000` synthetic POS + `1,000,000` synthetic Mobile across `59` protected staging files; `plan_sha256: b60bfe0618fecea2b48c627330277ec7b8f0be81d6e064c058c592fab62e6aa1`).
- **27 dbt models, 6 dbt sources & 243 registered data tests** (`195` schema/column tests + `48` singular SQL tests) compiled cleanly via offline `dbt parse` inside the Airflow `3.4.1` `LOCAL_DRY_RUN` DAG (`0` executed Snowflake statements / `0` live data tests).
- **355 passing Linux regression tests** (`0` skipped, `209` subtests) in `requirements-linux.lock` & GitHub Actions CI (`354 passed, 1 skipped` on non-elevated Windows `WinError 1314`).
- **Zero known Python lockfile CVEs** (`114` pinned dependencies across `4` lockfiles audited with `pip-audit 2.10.1`; remediated `CVE-2025-71176`) and green static Terraform `1.17.2` / Docker Compose CI validation (`34 s` CI run).

---

## 3. Architecture

The diagram below explicitly separates **locally implemented & verified** components from **prepared cloud-deferred** SQL/Terraform artifacts and **V2 streaming extensions**:

```mermaid
flowchart TD
    subgraph LocalSources["Data Sources (Local Verification Set)"]
        WEB["REES46 Web CSV (42.45M available / 10K staged / 10M benchmarked)"]
        CRM["Synthetic PostgreSQL CRM (200K across 2 batches)"]
        POS["Synthetic Offline POS CSV (500K across 5 batches)"]
        APP["Synthetic Mobile JSONL (1M across 10 batches)"]
    end

    WEB --> ING["Python Ingestion Engine & Contract Validators"]
    CRM --> ING
    POS --> ING
    APP --> ING

    ING -->|"Accepted (1.71M) & Manifests (18)"| STG_LOCAL["Local S3-Emulated Staging (59 Protected Files)"]
    ING -->|"Quarantine on Violation"| Q_LOCAL["Local Quarantine Objects"]

    STG_LOCAL --> PLAN["Warehouse Manifest Validator & Planner (PLAN_VERIFIED)"]
    AF["Apache Airflow 3.4.1 Docker Stack (LOCAL_DRY_RUN)"] --> PLAN
    AF --> DBT_PARSE["Offline dbt Parse Gate (27 Models / 243 Tests Registered)"]

    subgraph VerifiedSQL["SQL Models & Logic (Verified via dbt parse + Jinja2/SQLite)"]
        DBT_STG["STAGING Views (4)"] --> DBT_INT["INTEGRATION & Bitemporal Identity Bridge (12)"]
        DBT_INT --> DBT_CORE["CORE SCD2 dim_customer, 4 Dims, 3 Facts (8)"]
        DBT_CORE --> DBT_MARTS["MARTS Candidate Tables: 360, Segments, Features (3)"]
    end

    DBT_MARTS -.->|"Rendered Mart SQL"| PBI_DEMO["Power BI Synthetic SQLite Demo (.pbix, 600 Customers)"]

    subgraph CloudDeferred["Cloud-Deferred Infrastructure & Live Execution (INR 0)"]
        TF_S3["AWS S3 + IAM (Terraform Static Validated)"]
        SF_LIVE["Snowflake RAW / STAGING / CORE / MARTS / AUDIT (COPY INTO, dbt run/test)"]
        BI_LIVE["Live Snowflake Power BI Refresh"]
        TF_S3 -.-> SF_LIVE -.-> BI_LIVE
    end

    subgraph V2Stream["Deferred Beyond V1"]
        KAFKA["Apache Kafka + Snowpipe Streaming"]
    end

    STG_LOCAL -.->|"Prepared Template (Deferred)"| TF_S3
    PLAN -.->|"Prepared COPY Templates (0 Executed)"| SF_LIVE
    DBT_MARTS -.->|"Production Serving (Deferred)"| SF_LIVE
```

---

## 4. Technology Stack

| Technology | Role in Customer360 | Verification Scope |
|---|---|---|
| **Python `3.13.9`** | Streaming ingestion, contract validation, SHA-256 lineage, dry-run planner, benchmark harness, Jinja2/SQLite test harness | Verified locally & in CI (`355` Linux / `354` Windows tests) |
| **Snowflake SQL & dbt Core `1.12.8` (`dbt-snowflake 1.12.6`)** | `RAW` / `AUDIT` DDL, `27` dbt models (`STAGING`, `INTEGRATION`, `CORE`, `MARTS`), `8` macros, `243` registered data tests | SQL/Jinja logic verified via `dbt parse` + SQLite fixtures; live Snowflake deferred |
| **PostgreSQL** | Operational synthetic CRM source (`customer360_crm`, keyset + 24 h lookback) & Airflow metadata DB | Local Docker containers & unit/integration mocks |
| **Apache Airflow `3.4.1`** | Containerized orchestration (`LocalExecutor`, `customer360_batch_pipeline` `LOCAL_DRY_RUN` DAG) | Live 4-task local container dry-run verified |
| **Terraform `1.17.2` & AWS S3 / IAM** | Private S3 bucket (`versioning`, incomplete-multipart lifecycle, SSE-S3, Block Public Access) & IAM trust scaffolding | `terraform fmt` / `validate` passed locally & in CI; `terraform apply` deferred |
| **Docker & Docker Compose** | Reproducible Airflow `3.4.1` + `/home/airflow/dbt-venv` runtime & PostgreSQL stack | Verified locally (`127.0.0.1` loopback, `:ro` mounts) & Compose CI check |
| **Power BI Desktop** | Three-page synthetic portfolio demonstration (`Customer360_Synthetic_Demo.pbix`) | Local SQLite/CSV fixture (`600` customers, `10/10` SQL checks) |
| **GitHub Actions & `pip-audit 2.10.1`** | Automated Python regression, Terraform/Compose static validation, and PyPI advisory scanning | Verified green on `main` (Run #2, `34 s`, `0` known CVEs) |
| **Apache Kafka / Snowpipe Streaming** | Planned near-real-time event ingestion extension | **Deferred to V2** (design placeholder only) |

---

## 5. Core Pipeline Capabilities

- **Streaming Ingestion, Contracts & Audit**:
  - Processes bounded `100,000`-row batches (`30,000` for PostgreSQL CRM lookback), isolating accepted and rejected rows into deterministic gzipped objects (`mtime=0`, UTF-8) published via same-volume `os.link` before committing manifests (`18` manifests, `38` objects, `1,710,000` accepted records, `0` rejected).
  - Separates real [REES46](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) web events (`is_synthetic = false`) from synthetic CRM, POS, and Mobile sources (`is_synthetic = true`).
- **Bitemporal Identity Resolution (`bridge_customer_identity`)**:
  - Resolves channel evidence through `int_identity_evidence`, `int_identity_candidates`, `int_identity_conflicts`, `int_identity_decisions`, `int_identity_periods`, and `int_identity_assignments` before keyed `MERGE` into bitemporal intervals (`[valid_from, valid_to)` effective, `[known_from, known_to)` knowledge).
  - Evaluated offline in SQLite against an independent `415`-identity synthetic holdout (`knowledge_12`): **`601` TP, `0` FP, `4` FN (`100%` precision, `99.3388%` recall, `96.8675%` coverage)**. *(Controlled synthetic fixture metric, not claimed as real warehouse accuracy across the full `1.71M` dataset.)*
- **Dimensional Modeling (`CORE`) & Candidate Marts (`MARTS`)**:
  - `5` conformed dimensions (`dim_customer` SCD Type 2 with gap preservation, `dim_product`, `dim_channel`, `dim_date`, `dim_store`) and `3` independent facts (`fact_events`, `fact_transactions`, `fact_sessions` excluding missing/ambiguous sessions from aggregates while keeping raw events).
  - `3` single-cutoff candidate tables (`mart_customer_360`, exclusive rule-based `mart_customer_segments`, and strictly pre-cutoff `mart_customer_features` with `7d`, `30d`, and `lifetime` windows anchored on `ACTUAL_INGESTION` availability).
- **Local Dry-Run Orchestration (`customer360_batch_pipeline`)**:
  - Enforces manual `LOCAL_DRY_RUN` gating (`preflight` → `validate_staged_batches` → `parse_transformations` → `confirm_dry_run`) over read-only container mounts without mutating checkpoints, writing to Snowflake, or executing dbt tests remotely.

---

## 6. Benchmark Comparison & Methodology

Paired comparative benchmarks executed on a native Windows 11 laptop (`Intel Core i5-12450HX`, `8C/12T`, `16 GiB` RAM, Python `3.13.9`, `psutil 7.0.0`, batch size `100,000`, `uncontrolled_os_page_cache`) comparing pre-optimization commit `a2aecc51` against the Phase 10.5 optimized pipeline:

| Workload & Sample Size | Original Wall / Rate | Optimized Wall / Rate | Wall Delta | Throughput Gain | Peak Working Set (Opt) |
|---|---:|---:|---:|---:|---:|
| **Web `10K`** (`1` batch, `n = 1`) | `14.76 s` / `677.60 rec/s` | `14.22 s` / `703.25 rec/s` | `-3.65%` | `+3.79%` | `48.37 MiB` |
| **Web `100K`** (`1` batch, `n = 1`) | `17.98 s` / `5,562.22 rec/s` | `17.78 s` / `5,625.17 rec/s` | `-1.12%` | `+1.13%` | `162.63 MiB` |
| **Web `1M`** (`10` batches, `n = 3` median) | `58.17 s` / `17,189.98 rec/s` | `46.97 s` / `21,291.86 rec/s` | **`-19.27%`** | **`+23.86%`** | `222.44 MiB` |
| **Web `10M`** (`100` batches, `n = 1`) | `454.60 s` / `21,997.30 rec/s` | `341.49 s` / `29,283.51 rec/s` | **`-24.88%`** | **`+33.12%`** | `231.92 MiB` |
| **Warehouse Dry-Run Planning** (`18` batches / `1.71M` accepted / `1.91M` physical rows, `n = 3` median) | `11.81 s` / `144,774.73 rec/s` | `11.48 s` / `148,943.81 rec/s` | `-2.80%` | `+2.88%` | `20.30 MiB` |

- **Key Optimizations**: Module-level `re.Pattern` compilation (`validate_web_row`, `lineage.py`), reused SHA-256 hash-state prefixes eliminating duplicate occurrence-key hashing, positional `csv.writer` serialization (`write_gzip_csv_rows`), and single-width precomputed checks in `warehouse_manifest.py`.
- **Integrity & Limitations**: All `18` paired measurements exited `0` with `0` rejected records, byte-identical compressed outputs, and matching plan digest (`b60bfe06...`). Warehouse planning remains gzip/CSV-I/O-bound (ranges overlapped at `n = 3`). Results measure single-host local Python throughput under warm OS page caching and do **not** represent cloud warehouse query SLAs. Full details: [performance_baseline.md](docs/benchmarks/performance_baseline.md) and [performance_optimization.md](docs/benchmarks/performance_optimization.md).

---

## 7. Power BI Synthetic Demonstration

The local [Customer360_Synthetic_Demo.pbix](dashboards/power_bi/Customer360_Synthetic_Demo.pbix) (`264,058` bytes) showcases the rendered SQL logic of `mart_customer_360`, `mart_customer_segments`, and `mart_customer_features` against a generated `600`-customer SQLite fixture (`SYNTHETIC_SQLITE_DEMO_NOT_WAREHOUSE`, `0` Snowflake connections):

- **Three Interactive Pages**: *Executive Overview*, *Customer 360*, and *AI Feature Analytics*.
- **Verified Demo Fixture Metrics**: `600` known synthetic customers (`560` current, `40` historical activity), `520` active (`86.67%`), `560` feature-eligible (`93.33%` coverage), `846` web events, `704` mobile events, `765` seven-day digital events, `502` POS transactions (`631,394.50` synthetic unlabelled units), **`10/10`** local SQL quality checks passed.
- Guide & DAX measures: [dashboards/power_bi/README.md](dashboards/power_bi/README.md) and [measures.dax](dashboards/power_bi/measures.dax).

---

## 8. Repository Structure & Portable Quickstart

### Repository Structure

```text
Customer_360/
├── .github/workflows/ci.yml                 # Automated pytest, Terraform, Compose & pip-audit CI
├── airflow/                                 # Dockerfile, dbt virtualenv lockfile, LOCAL_DRY_RUN DAG
├── dashboards/power_bi/                     # Synthetic SQLite demo generator, DAX measures, .pbix
├── dbt_project/                             # 27 models (staging/int/core/marts), 8 macros, 48 singular tests
├── docs/
│   ├── architecture/                        # Ingestion, dimensional model (ER), transformation docs
│   ├── benchmarks/                          # Pre/post-optimization methodology and results
│   ├── data_dictionary/                     # Full 6-schema (RAW..AUDIT) data dictionary
│   ├── runbooks/                            # Local setup, operations & troubleshooting runbook
│   └── security/                            # Dependency hardening, COST-001/SEC-004, CI audit logs
├── infrastructure/                          # PostgreSQL init, Snowflake 01..13 SQL, Terraform S3/IAM
├── src/                                     # Data generators, channel ingestion, warehouse planner, validation
├── tests/                                   # Unit & SQLite/Jinja integration suites
├── docker-compose.yml                       # Local Airflow 3.4.1 + Postgres stack
├── requirements*.lock                       # Native Windows & Linux Python 3.13.9 lockfiles
└── .env.example                             # Secret placeholder template (.env is gitignored)
```

### Portable Quickstart (From Repository Root)

Works directly on a fresh clone without downloading `rees46/2019-Oct.csv`:

```bash
# 1. Create an isolated Python 3.13.9 environment (Linux/macOS example; Windows uses .venv\Scripts\Activate.ps1 + requirements-windows-py313.lock)
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install --no-cache-dir --no-deps -r requirements-linux.lock
python -m pip check

# 2. Run the automated regression test suite
python -B -m pytest -p no:cacheprovider tests -rs -q

# 3. Generate the synthetic Power BI demo CSVs outside the repository
python -B dashboards/power_bi/generate_demo.py --output ../Customer360_BI_Demo
```

For full source generation, Airflow `3.4.1` `LOCAL_DRY_RUN` execution, Docker Compose secrets setup, benchmarks, Terraform checks, and troubleshooting, see [local_setup_and_runbook.md](docs/runbooks/local_setup_and_runbook.md).

---

## 9. Documentation Hub

- **Setup & Operations**: [Local Setup, Operational Runbook & Troubleshooting](docs/runbooks/local_setup_and_runbook.md)
- **Dimensional Model & ER Diagram**: [Dimensional Model Architecture](docs/architecture/customer360_dimensional_model.md)
- **Data Dictionary (`RAW` → `AUDIT`)**: [Warehouse Data Dictionary](docs/data_dictionary/customer360_data_dictionary.md)
- **Pipeline Architecture Docs**: [CRM Ingestion](docs/architecture/crm_ingestion.md) · [POS & Mobile Ingestion](docs/architecture/pos_mobile_ingestion.md) · [Warehouse Ingestion](docs/architecture/warehouse_ingestion.md) · [Transformation Pipeline & Phase 06–08 Verification](docs/architecture/transformation_pipeline.md)
- **Benchmarks**: [Pre-Optimization Baseline](docs/benchmarks/performance_baseline.md) · [Phase 10.5 Optimization Report](docs/benchmarks/performance_optimization.md)
- **Security, Hardening & CI**: [Dependency & Airflow 3.4.1 Hardening](docs/security/step_10_6_4_dependency_and_runtime_hardening.md) · [Snowflake Cost Controls & S3 Lifecycle](docs/security/step_10_6_5_cost_controls_and_s3_hardening.md) · [CI & Dependency Auditing](docs/security/step_10_7_ci_and_dependency_auditing.md)
- **Analytics Showcase**: [Power BI Synthetic Demo Guide](dashboards/power_bi/README.md)

---

## 10. Development Status & Remaining Limitations

| Component / Capability | Current Status | Verification Boundary |
|---|---|---|
| Local ingestion pipelines (`web`, `crm`, `pos`, `mobile`) | **Completed & verified locally** | `18` batches, `1,710,000` accepted records; `10M` web scale benchmarked |
| Warehouse manifest validator, planner & replay logic | **Completed & verified locally** | `18` batches planned (`PLAN_VERIFIED`); loader tested against mocks |
| dbt models (`27`), macros (`8`), sources (`6`), tests (`243`) | **Implemented & offline-verified** | Parsed offline (`DBT_PARSE_VERIFIED`) & SQLite Jinja tested; live Snowflake deferred |
| Airflow `3.4.1` Compose stack (`customer360_batch_pipeline`) | **Verified locally (`LOCAL_DRY_RUN`)** | Manual 4-task dry-run verified; scheduled runs & non-interactive CRM secrets pending |
| Power BI synthetic demonstration | **Completed locally** | SQLite/CSV demo fixture only (`SYNTHETIC_SQLITE_DEMO_NOT_WAREHOUSE`) |
| Terraform AWS S3/IAM & Snowflake cost/RBAC SQL | **Statically validated (`INR 0`)** | `terraform validate` & policy unit tests passed; live provisioning deferred |
| CI & Python dependency security (`pip-audit`) | **Verified green on `main`** | PyPI advisory scan (`0` known CVEs in lockfiles); container OS scanning deferred |
| Live Snowflake execution, full-data accuracy & live BI | **Cloud-deferred** | Pending authorized AWS & Snowflake accounts |
| Kafka & Snowpipe Streaming / online ML serving | **Deferred to V2** | Out of V1 batch scope |

**Key Known Limitations**: REES46 cloud redistribution remains unresolved; deterministic SHA-256 IDs are pseudonymous identifiers rather than anonymization; Airflow dev `SimpleAuthManager` is restricted to `127.0.0.1` and must be replaced before non-local exposure; container OS CVE scanning (`Trivy`/`Grype`) and artifact hash pinning (`--require-hashes`) remain future hardening items; `src/utils/lineage.py` retains `TD-10.5-001` (duplicate identical `pos_batch_id`) pending post-benchmark cleanup.

---

## Author

**Anuj Pradeep Pawar** — Independent Data Engineering Portfolio Project · [GitHub Profile](https://github.com/Anujpawar05)
