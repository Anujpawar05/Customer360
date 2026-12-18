# Customer360 — Local Setup, Operational Runbook, and Troubleshooting Guide

This runbook provides reproducible setup, execution, validation, and recovery procedures for the **Customer360** platform using the repository's verified entry points and configuration.

- **Current cost boundary**: **`INR 0`** (zero cloud provisioning or spend).
- **Local vs. cloud boundary**: Everything in Sections 1–9 executes locally (host Python, Docker Compose Airflow `3.4.1`, offline dbt parsing, SQLite/Jinja integration suites, Terraform static validation, and GitHub Actions CI). Live AWS S3 provisioning, live Snowflake DDL/`COPY INTO`/`MERGE`, runtime `dbt run`/`build`/`test`, live Power BI Snowflake connectivity, and V2 streaming remain **cloud-deferred**.

---

## 1. Prerequisites & Environment Modes

### 1.1 Hardware & Software Requirements

| Requirement | Verified Baseline / Minimum Guidance | Notes |
|---|---|---|
| **Operating System** | Windows 11 (`x86_64`) or Ubuntu 24.04 (`linux/amd64`) | Matches `.github/workflows/ci.yml` and host verification |
| **Memory (RAM)** | `16 GiB` recommended for full `10M` benchmarks + Docker stack | Peak `10M` ingestion working set observed at `231.92 MiB`; Docker Desktop / Airflow + PostgreSQL requires several GiB |
| **Disk Space** | `>= 10 GiB` free recommended when running full REES46 source + benchmarks | Raw `2019-Oct.csv` is `5.67 GB` (`5,668,612,855` B); benchmark runs reserve `~3.04 GB` peak working headroom |
| **Filesystem** | Single local NTFS or ext4/APFS volume supporting **hard links** (`os.link`) | Staging publication uses atomic same-volume `os.link`; cross-volume staging or sandboxed `os.link` blocks fail |
| **Python** | `Python 3.13.9` | Pinned in CI and host lockfiles |
| **Containers** | Docker Engine + Docker Compose v2 | Runs pinned `customer360-airflow:3.4.1-dbt-locked` (`linux/amd64`) and `postgres` services |
| **IaC Tooling (Optional)** | Terraform `1.17.2` | Required only for local `terraform fmt` / `terraform validate` |
| **BI Viewer (Optional)** | Power BI Desktop (Windows) | Required only to open `dashboards/power_bi/Customer360_Synthetic_Demo.pbix` interactively |

### 1.2 Fresh Clone vs. Existing Environment With Local Staging

Before running ingestion or orchestration commands, verify which state your workspace is in:

- **Fresh Git Clone**:
  - Source datasets (`rees46/2019-Oct.csv`, generated CRM/POS/mobile fixtures) and `rees46/local_staging/` are excluded via [.gitignore](../../.gitignore) and are **not** downloaded by `git clone`.
  - Automated unit/integration tests (`tests/`), Terraform static validation, Power BI demo CSV generation (`generate_demo.py`), and GitHub Actions CI checks run **without** `rees46/` raw data or `local_staging/`.
  - Running `web_pipeline`, `validate_staged_batches`, or Airflow `LOCAL_DRY_RUN` requires generating/populating `rees46/` and `rees46/local_staging/` first (Section 4).
- **Existing Environment Containing `rees46/local_staging/`**:
  - Canonical `rees46/local_staging/` contains **`59` protected files** (`18` batch manifests, `38` raw/quarantine/archive objects + receipts representing **`1,710,000`** accepted records and `0` rejected records, plus `checkpoints/crm.json`).
  - Treat existing committed staging files as **immutable**. Do not delete, overwrite, or regenerate staging objects unless intentionally rebuilding an isolated staging directory (e.g., via `--staging-dir` or resetting a disposable test copy).

### 1.3 Repository Clone

```bash
git clone <repository-url>
cd Customer_360
```

Run all commands below from the **repository root** unless noted otherwise.

---

## 2. Isolated Python `3.13.9` Setup & Dependency Installation

Do not install project packages into a global system or Anaconda base environment. Always create an isolated virtual environment and install using `--no-deps` against the platform lockfiles ([requirements-windows-py313.lock](../../requirements-windows-py313.lock), [requirements-linux.lock](../../requirements-linux.lock)).

### 2.1 Windows (`win_amd64`, Python `3.13.9`)

```powershell
py -3.13 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --no-cache-dir --no-deps -r requirements-windows-py313.lock
python -m pip check
python -B -m pytest -p no:cacheprovider tests -rs -q
```

- **Locked package count**: `12` exact pins (`colorama`, `iniconfig`, `Jinja2`, `MarkupSafe`, `packaging`, `pluggy`, `psutil`, `psycopg`, `psycopg-binary`, `Pygments`, `pytest==9.0.3`, `tzdata`).
- **Expected host test result**: **`354 passed, 1 skipped, 0 failed`** (`test_symlink_escape_manifest_rejected_before_read` skips under non-elevated Windows `WinError 1314`; see Section 9.1).

### 2.2 Linux (`linux/amd64`, Python `3.13.9`)

```bash
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install --no-cache-dir --no-deps -r requirements-linux.lock
python -m pip check
python -B -m pytest -p no:cacheprovider tests -rs -q
```

- **Locked package count**: `10` exact pins (same suite excluding Windows-only `colorama` and `tzdata`).
- **Expected result**: **`355 passed, 0 skipped, 0 failed`**.

### 2.3 Security Audit Tooling (Separate Environment)

Keep scanner packages isolated from runtime/dev environments using [requirements-security-tools.lock](../../requirements-security-tools.lock):

```bash
python3.13 -m venv .venv-audit
source .venv-audit/bin/activate
python -m pip install --no-cache-dir --no-deps -r requirements-security-tools.lock
python -m pip check
for req in requirements-linux.lock requirements-windows-py313.lock requirements-security-tools.lock airflow/requirements-dbt.lock; do
  pip-audit --no-deps --disable-pip --strict --vulnerability-service pypi -r "${req}" --progress-spinner off
done
```

---

## 3. Secure `.env` Configuration

Compose services read runtime secrets strictly from environment interpolation defined in [.env.example](../../.env.example):

```text
CRM_DB_PASSWORD=
AIRFLOW_DB_PASSWORD=
AIRFLOW_FERNET_KEY=
AIRFLOW_JWT_SECRET=
AIRFLOW_API_SECRET_KEY=
```

1. Copy `.env.example` to `.env` in the repository root (already excluded by `.gitignore`).
2. Populate each variable with a strong, locally generated random value:
   - Passwords / API / JWT secrets: e.g., `python -c "import secrets; print(secrets.token_urlsafe(32))"` run locally without saving outputs to tracked files.
   - `AIRFLOW_FERNET_KEY`: generate a valid 32-byte URL-safe base64 Fernet key (e.g., via `python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"` inside an environment with `cryptography`, such as the Airflow image).
3. Never commit `.env` or `airflow/config/simple_auth_manager_passwords.json`, and never paste credential values into logs or terminal transcripts.
4. For CI-style Compose syntax validation **without** a `.env` file, pass non-secret placeholder values inline as shown in Section 8.3.

---

## 4. Source Data Acquisition, Synthetic Generation & Local Staging

### 4.1 REES46 Web Source Acquisition & Licensing Boundary

- **Real Web Dataset**: [REES46 October 2019 e-commerce events](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) (`2019-Oct.csv`).
- **Local placement**: `rees46/2019-Oct.csv` (`5,668,612,855` bytes; expected SHA-256 `fedd938409b5f836ec89b39c861b13dad99fc7cd9beb1fddd97a2d50488b5b80`).
- **Redistribution restriction**: Cloud redistribution and public hosting rights remain unresolved. **Never** commit `2019-Oct.csv` to Git or upload it to cloud buckets without explicit legal authorization.

### 4.2 Fresh-Clone Synthetic Generation & Local Staging Sequence

Skip this entire subsection if `rees46/local_staging/` already holds the verified `59` baseline files. On a fresh clone (after placing `rees46/2019-Oct.csv`):

1. **Generate synthetic source files & source manifests**:
   ```bash
   python -B src/data_generator/extract_web_users.py
   python -B src/data_generator/generate_crm.py
   python -B src/data_generator/extract_product_catalog.py
   python -B src/data_generator/generate_pos.py
   python -B src/data_generator/generate_mobile.py
   python -B src/data_generator/validate_sources.py
   python -B src/data_generator/validate_identity.py
   python -B src/data_generator/create_source_manifest.py
   ```
2. **Ingest baseline Web (`10,000`), POS (`500,000`), and Mobile (`1,000,000`) batches**:
   ```bash
   python -B -m src.ingestion.web_pipeline --limit 10000
   python -B -m src.ingestion.pos_pipeline
   python -B -m src.ingestion.mobile_pipeline
   ```
3. **CRM PostgreSQL extraction** (`crm_pipeline.py`):
   - `crm_pipeline.py` connects to `host="crm-postgres"`, `port=5432`, `dbname="customer360_crm"`, `user="crm_reader"`, prompting interactively via `getpass` (`CRM password: `):
   ```bash
   python -B -m src.ingestion.crm_pipeline --staging-dir rees46/local_staging --cutoff <UTC_ISO_CUTOFF>
   ```
   - Supports optional `--previous-watermark <UPDATED_AT> <CRM_CUSTOMER_ID>`; checkpoint state is managed separately via `src/ingestion/crm_checkpoint.py`.
   - Re-running any source pipeline against identical inputs verifies existing immutable objects cleanly without overwriting committed batches.

---

## 5. Docker Compose & Airflow `3.4.1` `LOCAL_DRY_RUN` Runbook

### 5.1 Architecture & Safety Controls ([docker-compose.yml](../../docker-compose.yml))

- **Airflow Image**: `customer360-airflow:3.4.1-dbt-locked` built from [airflow/Dockerfile](../../airflow/Dockerfile) (`apache/airflow@sha256:3279dee69259e0f1f0009c42a46fde793572d36dd1fa78632cdc0654a0dcdabb`, `airflow/constraints-3.4.1-py312-override.txt`, `urllib3==2.8.1`, isolated `/home/airflow/dbt-venv` pinned by [airflow/requirements-dbt.lock](../../airflow/requirements-dbt.lock)).
- **PostgreSQL Images**: `postgres@sha256:5db6dac2ef5dcff512f4f00a009c3c332b9f2f28f24277175bf3e4a3d02ef83a` (`airflow-postgres` and independent `crm-postgres`, zero host-published ports).
- **Network & Auth Isolation**:
  - `airflow-api-server` binds strictly to **`127.0.0.1:8081:8080`**.
  - `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS: "admin:admin"`, `ALL_ADMINS: "false"`, password file isolated under `./airflow/config` mounted **only** on `airflow-api-server`.
- **Read-Only Project Mounts**: `./airflow/dags`, `./airflow/plugins`, `./dbt_project` (`/opt/customer360/dbt:ro`), `./src` (`/opt/customer360/src:ro`), `./infrastructure` (`/opt/customer360/infrastructure:ro`), `./rees46/local_staging` (`/opt/customer360/rees46/local_staging:ro`).

### 5.2 First-Time Build & Startup (Fresh Local Environment Only)

> **Warning for existing environments**: Do **not** rebuild images or restart/re-init an already deployed Airflow metadata DB without following Section 10 safeguards.

```bash
# 1. Build the locked Airflow + dbt image
docker build -t customer360-airflow:3.4.1-dbt-locked -f airflow/Dockerfile airflow

# 2. Initialize metadata schema once (profile "setup")
docker compose --profile setup run --rm airflow-init

# 3. Start core Airflow services (crm-postgres optional unless running CRM ingestion)
docker compose up -d airflow-postgres airflow-api-server airflow-scheduler airflow-dag-processor
```

Confirm all four services report healthy/running (`docker compose ps`), and retrieve the generated local UI password from `airflow/config/simple_auth_manager_passwords.json` without printing it to shared logs.

### 5.3 Triggering `customer360_batch_pipeline` (`LOCAL_DRY_RUN`)

Defined in [customer360_batch_pipeline.py](../../airflow/dags/customer360_batch_pipeline.py) (`schedule=None`, `catchup=False`, `max_active_runs=1`, `max_active_tasks=1`, `retries=0`).

1. Open `http://127.0.0.1:8081` (or trigger via CLI) and supply the **exact** required `conf` JSON (`validate_config` rejects extra keys or non-microsecond `Z` timestamps):
   ```json
   {
     "mode": "LOCAL_DRY_RUN",
     "identity_knowledge_cutoff_utc": "2026-12-17T15:24:57.387293Z"
   }
   ```
   Or via CLI:
   ```bash
   docker compose exec airflow-api-server airflow dags trigger customer360_batch_pipeline \
     --conf '{"mode":"LOCAL_DRY_RUN","identity_knowledge_cutoff_utc":"2026-12-17T15:24:57.387293Z"}'
   ```
2. Verify all **4 tasks** execute sequentially and succeed:
   - `preflight`: confirms `/opt/customer360/dbt/dbt_project.yml`, `rees46/local_staging/manifests`, `rees46/local_staging/raw`, `infrastructure/snowflake/11_copy_into.sql`, and `/home/airflow/dbt-venv/bin/dbt`.
   - `validate_staged_batches`: expects `status == "PLAN_VERIFIED"`, `batches == 18` (`crm=2, mobile=10, pos=5, web=1`), `accepted_records == 1710000`, `rejected_records == 0`, `copy_operations_planned == 18`, `plan_sha256 == "b60bfe0618fecea2b48c627330277ec7b8f0be81d6e064c058c592fab62e6aa1"`, `warehouse_statements_executed == 0`.
   - `parse_transformations`: expects `status == "DBT_PARSE_VERIFIED"`, `sources == 6`, `models == 27`, `registered_data_tests == 243`, `executed_data_tests == 0`, `warehouse_statements_executed == 0`.
   - `confirm_dry_run`: expects `status == "LOCAL_DRY_RUN_VERIFIED"`, `checkpoint_advanced == false`, `publication_performed == false`.

---

## 6. Direct Local Warehouse Planning & Offline `dbt parse`

### 6.1 Host Dry-Run Plan Validation

Runs directly on the host against `rees46/local_staging/` with zero database connections or side effects:

```bash
python -B -c "import json; from src.orchestration.local_validation import validate_staged_batches; print(json.dumps(validate_staged_batches({'mode':'LOCAL_DRY_RUN','identity_knowledge_cutoff_utc':'2026-12-17T15:24:57.387293Z'}), sort_keys=True))"
```

### 6.2 Container Offline `dbt parse`

If inspecting dbt compilation inside the running `airflow-scheduler` container without triggering the DAG, invoke `parse_transformations` (uses an isolated temporary `profiles.yml` with placeholder Snowflake config and `DBT_SEND_ANONYMOUS_USAGE_STATS=false`):

```bash
docker compose exec airflow-scheduler python -B -c \
  "import json; from src.orchestration.local_validation import parse_transformations; print(json.dumps(parse_transformations({'mode':'LOCAL_DRY_RUN','identity_knowledge_cutoff_utc':'2026-12-17T15:24:57.387293Z'}), sort_keys=True))"
```

### 6.3 Critical Distinction: Offline Validation vs. Live Snowflake `dbt run` / `dbt test`

| Capability | Offline `validate_staged_batches` + `dbt parse` | Live Snowflake `COPY INTO` + `dbt run` / `dbt test` |
|---|---|---|
| **Network / Cloud Connection** | None (`target: offline`, placeholder account) | Authorized Snowflake + AWS S3 session |
| **Manifests & Object Checksums** | Verified locally (`SHA-256` + gzip CSV structural counts) | Executed against S3 stage + `INGESTION_BATCH_AUDIT` |
| **dbt Artifacts Checked** | Compiles Jinja, validates dependencies, schemas (`MARTS`), and registers `243` `severity: error` tests | Compiles & executes Snowflake DDL/DML (`stg_*`, `int_*`, `CORE`, `MARTS`) and runs all `243` tests |
| **Status** | **Implemented & verified locally** | **Cloud-deferred** (`0` warehouse statements executed) |

---

## 7. Power BI Synthetic Demonstration Generation & Usage

1. Run the SQLite/Jinja mart integration tests and generate the synthetic demo dataset into a **new directory outside the repository**:
   ```bash
   python -B -m pytest -p no:cacheprovider tests/integration/test_power_bi_demo.py -q
   python -B dashboards/power_bi/generate_demo.py --output ../Customer360_BI_Demo
   ```
   `generate_demo.py` intentionally rejects output paths inside the repository root or existing directories so committed artifacts cannot be clobbered.
2. Expected outputs in the chosen external directory:
   - `demo_customer.csv` (`600` known synthetic customers; `560` current, `520` active, `560` feature-eligible [`93.33%`]; `0` live Snowflake data).
   - `mart_customer_360.csv`, `mart_customer_segments.csv`, `mart_customer_features.csv` (evidence of the rendered candidate mart SQL queries).
   - `demo_manifest.json` (`10/10` local SQL quality checks passed, CSV SHA-256s, control totals).
3. Open [Customer360_Synthetic_Demo.pbix](../../dashboards/power_bi/Customer360_Synthetic_Demo.pbix) (`264,058` bytes) in Power BI Desktop (`Executive Overview`, `Customer 360`, `AI Feature Analytics`). Do not commit exported CSVs or manifests into Git. Full report layout details are in [dashboards/power_bi/README.md](../../dashboards/power_bi/README.md).

---

## 8. Benchmarks, Terraform Static Validation & CI Verification

### 8.1 Web Ingestion & Planning Benchmarks (`src.validation.benchmark_harness`)

Requires `rees46/2019-Oct.csv` locally (full `10K`/`100K`/`1M`/`10M` suite takes several minutes and writes gitignored artifacts under `rees46/benchmarks/`):

```bash
# CLI options help
python -B -m src.validation.benchmark_harness --help

# Run single 1M benchmark
python -B -m src.validation.benchmark_harness --limits 1000000

# Run full four-scale suite (10K, 100K, 1M, 10M)
python -B -m src.validation.benchmark_harness
```

Reference baseline & paired Phase 10.5 optimization methodology/results (`10M` wall time `454.60 s -> 341.49 s`, `-24.88%`) appear in [performance_baseline.md](../benchmarks/performance_baseline.md) and [performance_optimization.md](../benchmarks/performance_optimization.md).

### 8.2 Terraform Static Validation (`INR 0`, Offline)

```bash
cd infrastructure/terraform
terraform fmt -check -recursive
terraform init -backend=false -lockfile=readonly
terraform validate
cd ../..
```

Validates formatting, dual-platform `.terraform.lock.hcl` (`hashicorp/aws 6.75.0`), `s3.tf` versioning/multipart lifecycle (`SEC-004`), and fail-closed `iam.tf` without AWS credentials or `terraform apply`.

### 8.3 Local Compose & CI Parity Checks

Reproduces [.github/workflows/ci.yml](../../.github/workflows/ci.yml) locally:

```bash
# Whitespace & trailing-newline hygiene
git diff --check

# Compose validation with non-secret placeholders
env \
  CRM_DB_PASSWORD=ci-placeholder-crm-db-password \
  AIRFLOW_DB_PASSWORD=ci-placeholder-airflow-db-password \
  AIRFLOW_FERNET_KEY=ci-placeholder-fernet-key \
  AIRFLOW_JWT_SECRET=ci-placeholder-jwt-secret \
  AIRFLOW_API_SECRET_KEY=ci-placeholder-api-secret-key \
  docker compose config --quiet
```

CI runs three jobs (`python-validation` on `ubuntu-24.04`, `infrastructure-validation` on `ubuntu-latest`, `dependency-audit` on `ubuntu-24.04`); Run #2 on commit `9b6a658` succeeded in `34 s` ([step_10_7_ci_and_dependency_auditing.md](../security/step_10_7_ci_and_dependency_auditing.md)).

---

## 9. Troubleshooting Guide

### 9.1 Windows Symlink Privilege Skip (`WinError 1314`)

- **Symptom**: Running `pytest` on Windows reports `354 passed, 1 skipped` with:
  `test_symlink_escape_manifest_rejected_before_read ... SKIPPED (OS symbolic-link privilege unavailable: [WinError 1314] A required privilege is not held by the client)`.
- **Root cause**: Non-elevated Windows accounts without `SeCreateSymbolicLinkPrivilege` cannot create OS symlinks via `Path.symlink_to(...)` in [test_warehouse_manifest.py](../../tests/unit/test_warehouse_manifest.py).
- **Resolution & verification**: Adjacent containment tests (`test_manifest_outside_root_rejected_before_read` and mocked `test_manifest_resolved_outside_root_rejected_before_read`) execute on non-elevated Windows and verify pre-read path-escape blocking (`SEC-006`). To execute the symlink test unskipped locally, enable Windows Developer Mode (or run in an elevated shell / Linux container / CI `ubuntu-24.04`, where all `355` tests pass).

### 9.2 Windows Application Control Blocking `psycopg_binary`

- **Symptom**: Under strict Windows Application Control policies, importing the native C extension bundled by `psycopg-binary` is blocked (`WinError`/DLL policy block), yet `psycopg` still functions.
- **Root cause**: `psycopg` automatically falls back to its pure-Python `python` backend wrapping the bundled `libpq` shared library when the compiled C extension cannot load.
- **Diagnosis & verification**:
  ```bash
  python -c "import psycopg; print(psycopg.__version__, psycopg.pq.__impl__, psycopg.pq.version())"
  ```
  - Linux (`requirements-linux.lock`): reports `3.3.10 binary ...`.
  - Restricted Windows (`requirements-windows-py313.lock`): reports `3.3.10 python ...` and passes the test suite without weakening OS Application Control policies.

### 9.3 Hardlink (`os.link`) Sandbox & Cross-Volume Failures

- **Symptom**: Staging publisher tests fail with `PermissionError: [WinError 5] Access is denied` (observed across `37` hardlink-dependent unit tests inside restricted agent sandboxes) or `OSError: [Errno 18] Invalid cross-device link` (`EXDEV`).
- **Root cause**: [storage.py](../../src/utils/storage.py) `publish_object()` uses atomic `os.link(source, destination)` for zero-copy immutable object publication from a temporary directory inside the target staging root.
- **Resolution**: Execute ingestion pipelines and the full `pytest` suite from a **standard unsandboxed host shell** on a single NTFS/ext4 filesystem that permits hard links (never point temp staging to a different drive/volume than the destination staging directory).

### 9.4 `pytest` Collection Errors & Cache Permission Failures

- **Symptom**: `pytest` fails with `ModuleNotFoundError: No module named 'src'`, `PermissionError` creating `.pytest_cache` or `__pycache__`, or `python path/to/script.py` fails to import `src.*`.
- **Root cause & fixes**:
  1. **Always run from repository root** using module mode (`python -B -m pytest -p no:cacheprovider tests -q`).
  2. **`-B` + `-p no:cacheprovider`**: Prevents writing `.pyc` / `.pytest_cache` files into read-only mounts or restricted workspaces.
  3. **Avoid direct `.py` path invocation in sub-folders**: Running `python some_subdir/helper.py` places `some_subdir/` on `sys.path[0]` instead of the repository root; use `python -B -m <module.path>` or `python -B -c "..."` from repo root so `""` (`cwd`) resolves `src`.

### 9.5 `LF` vs. `CRLF` Line-Ending Mismatches (`core.autocrlf`)

- **Symptom**: Cross-worktree SHA-256 checks differ despite identical source code (for example, `src/validation/benchmark_harness.py` checking out as `32,691` bytes CRLF on Windows vs `31,914` bytes LF), or `git diff --check` / shell scripts inside Linux Docker containers fail on `\r`.
- **Root cause**: Windows Git configured with `core.autocrlf = true` converts `LF` blobs to `CRLF` in working trees, while Linux containers and deterministic writers (`lineterminator="\n"`) operate on `LF`.
- **Resolution**:
  - Run `git diff --check` before staging/committing to detect whitespace/EOF issues.
  - Keep container-mounted scripts (`airflow/`, `dbt_project/`) clean (`LF`), and normalize `CRLF -> LF` only during cross-OS file-hash comparisons without rewriting tracked production files unnecessarily.

---

## 10. Airflow Metadata Backup, Migration & Rollback Safeguards

Controlled container/metadata operations (established during the Airflow `3.4.0 -> 3.4.1` upgrade in [step_10_6_4_dependency_and_runtime_hardening.md](../security/step_10_6_4_dependency_and_runtime_hardening.md)) **must never be executed automatically or without explicit operator approval before every state-changing stage**:

1. **Isolated Rehearsal Before Live Mutation**:
   - Rehearse `airflow db migrate` against a disposable PostgreSQL container (`--pull=never`, internal-only Docker network, zero host ports) using a verified custom-format backup (`pg_dump -U airflow -Fc`).
   - Programmatically verify dump SHA-256, `pg_restore --single-transaction --exit-on-error`, Core/FAB Alembic revisions (`b4f1a7d2c903`, `20f2f9e27083`), schema-only `pg_dump -s` fingerprints, `8` critical table counts, ownership/privileges, and read-only Fernet decryption checks.
2. **Pre-Upgrade Readiness & Strict Quiescence**:
   - Confirm no running/queued/nonterminal DAG runs or task instances exist.
   - Stop `airflow-api-server` **first** to block new submissions, stop `airflow-scheduler` and `airflow-dag-processor`, verify zero active `airflow` client sessions in `pg_stat_activity`, and capture a fresh quiesced backup outside the Git repository under DACL-protected permissions (`FullControl` restricted to current user SID).
   - Leave `crm-postgres` container, volume, and lifecycle state untouched.
3. **Resumable Gating & Zero-Secret State Manifest**:
   - Track stages (`READINESS`, `BACKUP`, `MIGRATE`, `RECREATE`) in a protected external manifest with **zero** stored passwords, tokens, or Fernet keys, requiring explicit operator sign-off before each mutating step.
4. **Recovery-First Rollback**:
   - On failure or rollback approval, restore the verified dump into a separate `airflow_recovery_*` database and validate pre-migration revisions (`02ca36b0235b`), schema fingerprint, and ownership **before** renaming databases (`airflow -> airflow_failed_*`, `airflow_recovery_* -> airflow`) and restoring exact original `docker-compose.yml` bytes.

---

## 11. Remaining Limitations, Cloud-Deferred Acceptance Criteria & Cost Boundary

| Area | Current Verified State | Remaining Limitation / Cloud-Deferred Acceptance Criterion |
|---|---|---|
| **Cloud Spend** | **`INR 0`** | Maintain resource monitor hard cap (`C360_RM`: `90% DO SUSPEND`, `100% DO SUSPEND_IMMEDIATE`) and warehouse timeouts (`1800 s` exec, `300 s` queue) on `XSMALL` `C360_WH` |
| **AWS Infrastructure** | Terraform static `fmt` / `validate` passed (`v1.17.2`, AWS provider `6.75.0`) | Live `terraform apply`, remote state backend, S3 bucket creation, and Snowflake `STORAGE_AWS_IAM_USER_ARN` / `sts:ExternalId` trust remain deferred |
| **Snowflake & dbt Runtime** | `6` sources, `27` models, `243` tests registered (`DBT_PARSE_VERIFIED`), Jinja2/SQLite logic verified | Live `COPY INTO`, transactional `MERGE` concurrency, `dbt run` / `dbt test` execution, `INGESTION_BATCH_AUDIT` / `DOWNSTREAM_BATCH_AUDIT` live writes, and production `schedule` triggers remain deferred |
| **CRM Automation** | Interactive `getpass` extraction + replay/lookback tests verified | Scheduled non-interactive CRM secrets manager integration and OS-level advisory lock on `crm.json` remain pending |
| **BI & Feature Consumption** | Local SQLite/CSV [Customer360_Synthetic_Demo.pbix](../../dashboards/power_bi/Customer360_Synthetic_Demo.pbix) verified | Live Snowflake Power BI DirectQuery/Import refresh and production feature store publishing remain deferred |
| **Code Hygiene & V2 Scope** | `CI` green (`python-validation`, `infrastructure-validation`, `dependency-audit`) | Duplicate `pos_batch_id` definition (`TD-10.5-001` in `src/utils/lineage.py`) retained intact until intentional cleanup; V2 real-time streaming and OS container vulnerability scanning (`Trivy`/`Grype`) remain deferred |

---

## 12. Command Verification Provenance

- **Executed & verified directly in this workspace session**:
  - `python -B -m pytest -p no:cacheprovider tests/integration/test_power_bi_demo.py -q` (`4 passed in 2.08 s`)
  - `python -B dashboards/power_bi/generate_demo.py --output <isolated_temp_dir>` (generated all `5` expected demo files cleanly; temp dir removed)
  - `python -B -m src.validation.benchmark_harness --help` (`exit 0`)
  - `python -B -c "import json; from src.orchestration.local_validation import validate_staged_batches; ..."` (`PLAN_VERIFIED`, `18` batches, `1,710,000` accepted, `plan_sha256` `b60bfe06...`)
  - `git diff --check` (`exit 0`)
- **Verified from CI / recorded repository closure documentation (not re-executed in this documentation-only step)**:
  - Full host & Linux CI test runs (`354 passed, 1 skipped` on Windows `requirements-windows-py313.lock`; `355 passed, 0 skipped` on Linux `requirements-linux.lock` & GitHub Actions Run #2)
  - Containerized Airflow `3.4.1` `LOCAL_DRY_RUN` DAG execution and isolated `parse_transformations` (`DBT_PARSE_VERIFIED`)
  - Terraform `fmt -check -recursive`, `init -backend=false -lockfile=readonly`, `validate`, `pip-audit`, and `docker compose config --quiet` (verified locally in Step 10.6.5 and in GitHub Actions Run #2 on `9b6a658`)
  - Full `10M` web ingestion benchmark suite (`benchmark_harness`)
