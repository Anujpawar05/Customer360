# Customer360 - Step 10.6.4 Dependency Security and Runtime Hardening

Documentation closure for **Step 10.6.4 (Dependency Security and Runtime Hardening)** against committed baseline `e640e0122c44fb91db9955d6b7529b1a3989096f` (`perf: optimize ingestion and warehouse validation with reproducible benchmarks`).

This record consolidates verified local configuration, dependency provenance, isolated migration rehearsal, controlled container deployment, post-deployment orchestration checks, regression results, the 18 pre-closure repository changes, and remaining local/cloud limitations without altering frozen pipeline architecture or provisioning cloud infrastructure (`INR 0` cloud spend).

---

## 1. Dependency Resolution, Upstream Provenance, Image Digests, and Runtime Verification

### 1.1 Host Python Dependencies and Windows Lock Reproducibility

- **Direct host declarations**:
  - `requirements.txt`: pins `Jinja2==3.1.6` and `psycopg[binary]>=3.2.11,<4` for local SQLite/Jinja integration checks, Power BI demo generation, and CRM PostgreSQL extraction.
  - `requirements-dev.txt`: includes `-r requirements.txt` plus `pytest==8.4.2` and optional telemetry dependency `psutil==7.0.0`.
- **Verified Windows Python `3.13.9` lockfile**: `requirements-windows-py313.lock` (`206` bytes, SHA-256 `CDAE4E1CB8C1667728707F2860B628D7203F6253B34EC3AF2F9B78992C514859`) records `12` exact package pins (`colorama==0.4.6`, `iniconfig==2.3.1`, `Jinja2==3.1.6`, `MarkupSafe==3.0.4`, `packaging==26.4`, `pluggy==1.7.0`, `psutil==7.0.0`, `psycopg==3.3.10`, `psycopg-binary==3.3.10`, `Pygments==2.21.0`, `pytest==8.4.2`, `tzdata==2026.6`).
- **Windows multi-environment verification**: Validated across two isolated Python `3.13.9` virtual environments with zero package version differences; both passed `352 passed, 1 skipped` regression runs and `psycopg 3.3.10` (`libpq 17.6`) smoke tests. In the first environment, Windows Application Control blocked loading the native `psycopg_binary` C extension, while the pure-Python `psycopg` backend with bundled `libpq 17.6` passed cleanly with no OS security policy changes.
- **Reproducibility scope**: `requirements-windows-py313.lock` establishes Python package-version reproducibility on Windows Python `3.13.9` only. It does **not** provide cross-operating-system parity or artifact wheel-hash pinning; `requirements-linux.lock` remains pending for Linux CI (`ubuntu-latest`).

### 1.2 Airflow Constraints Provenance and Container Dependency Pins

- **Upstream constraints provenance**: Retrieved official Airflow `3.4.1` Python `3.12` constraints from `https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt` (upstream Git commit `0db7415e05dd06d5a91a177f7f9c8b0fdebd6040`, generated `2026-12-11`; `19,159` bytes, SHA-256 `DBD0A9FE315EAB527FE1BCA014421BB03E046DC4E8B007E45ED067565F1A3C8E`).
- **Minimal constraints override**: `airflow/constraints-3.4.1-py312-override.txt` (`19,159` bytes) preserves all upstream `3.4.1` pins except substituting `urllib3==2.8.0` with `urllib3==2.8.1`, and is explicitly un-ignored for Docker build context via `airflow/.dockerignore`.
- **Airflow runtime (`airflow/Dockerfile`)**:
  - Pinned base image: `apache/airflow@sha256:3279dee69259e0f1f0009c42a46fde793572d36dd1fa78632cdc0654a0dcdabb` (`apache/airflow:3.4.1-python3.12`, `linux/amd64` manifest digest), running as non-root `USER airflow`.
  - Constrained installation: `apache-airflow==3.4.1`, `apache-airflow-providers-standard==1.22.1`, `apache-airflow-providers-cncf-kubernetes==12.0.0`, `apache-airflow-providers-common-sql==3.2.0`, and `urllib3==2.8.1` using `--constraint /tmp/constraints-3.4.1-py312-override.txt`, followed by `pip check`.
- **Isolated dbt environment (`/home/airflow/dbt-venv`)**:
  - Pinned via `airflow/requirements-dbt.lock` (`65` packages including `dbt-core==1.12.8`, `dbt-snowflake==1.12.6`, `dbt-common==1.39.0`, `snowflake-connector-python==5.2.0`, `cryptography==51.0.1`, `requests==2.34.2`, `PyYAML==6.0.4`), updated solely from `urllib3==2.8.0` to `urllib3==2.8.1` and verified with `pip check`.
  - Package metadata check note: `snowflake-connector-python==5.2.0` no longer declares `secure-local-storage` / `keyring` extras still requested by `dbt-snowflake==1.12.6`; current lock pins are retained until cloud credential-storage equivalence can be verified against live Snowflake.
- **Container digests & Compose configuration (`docker-compose.yml`)**:
  - Previous Airflow image: `customer360-airflow:3.4.0-dbt-locked` (`sha256:71727b3e02c7947a0d6ddadf63db77aa063cf16dc0ad09039257bb7b7212bdb7`).
  - Upgraded Airflow image: `customer360-airflow:3.4.1-dbt-locked` (`sha256:906c3f96caef4d2dc615f19992361b67d98be576aee1eda6591f06dcfa768afa`).
  - PostgreSQL service images (`airflow-postgres`, `crm-postgres`): `postgres@sha256:5db6dac2ef5dcff512f4f00a009c3c332b9f2f28f24277175bf3e4a3d02ef83a` with zero host-published ports.
  - Linux container runtime verification: verified `pip check` in both container Python environments (`444 -> 437` packages in main Airflow Python across `3.4.0 -> 3.4.1`; `66 -> 66` in `/home/airflow/dbt-venv`), DAG parsing across all four expected tasks, and offline dbt manifest parsing (`DBT_PARSE_VERIFIED`: `6` sources, `27` models, `243` registered data tests).
  - Compose security controls preserved/tightened: `./dbt_project:/opt/customer360/dbt:ro` (`SEC-003`), read-only source/infrastructure/staging/DAG/plugin mounts, `127.0.0.1:8081:8080` API binding, `AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS: "false"`, and isolated `./airflow/config` mount on `airflow-api-server` only.

### 1.3 Evidence Boundary: Configuration/Advisory Review vs. Vulnerability Scanning

Targeted version remediations addressed documented upstream advisories in `3.4.0` / `2.8.0`:
- `apache-airflow` / `apache-airflow-core`: `CVE-2026-101030`, `CVE-2026-137659` (fixed in `3.4.1`).
- Airflow official providers (`standard`, `cncf-kubernetes`, `common-sql`): `CVE-2026-120353` (upgraded to `1.22.1`, `12.0.0`, `3.2.0`; `common-ai` not installed).
- `urllib3`: `CVE-2026-141412`, `CVE-2026-141413`, `CVE-2026-141414`, `CVE-2026-141415` (upgraded `2.8.0 -> 2.8.1` in both container environments).
- Previously patched locks retained: `dbt-common==1.39.0` (`CVE-2026-29790`) and `snowflake-connector-python==5.2.0` (`CVE-2026-15925`, `CVE-2026-85525`, `CVE-2026-123859`).

No automated container image scanner or dependency vulnerability scanner (`Trivy`, `Grype`, `pip-audit`, `Snyk`) was executed during Step 10.6.4. Verification evidence consists of advisory target mapping, lockfile/digest pinning, `pip check`, and isolated runtime validation; **zero remaining vulnerabilities is not claimed**.

---

## 2. Isolated Migration Rehearsal, Controlled Deployment, and Rollback Safeguards

### 2.1 Isolated Migration Rehearsal (`3.4.0 -> 3.4.1`)

Before altering the active Compose stack, an isolated database migration rehearsal ran against a disposable container using the pinned PostgreSQL digest on an internal-only Docker network (`--pull=never`, zero published host ports) from a custom-format dump (`pg_dump -U airflow -Fc`):
- Verified identical SHA-256 checksums across in-container source dump, protected external host archive, and disposable target container archive before fail-fast restore (`pg_restore --single-transaction --exit-on-error`).
- Verified Core Alembic revision `b4f1a7d2c903` remained stable while Flask-AppBuilder (FAB) migrated `02ca36b0235b -> 20f2f9e27083`, adding `ab_user.token_generation`.
- Programmatically verified retention across `PRE_MIGRATION`, `POST_MIGRATE_PASS_1`, and `POST_MIGRATE_PASS_2` for all `73` metadata tables and all `8` critical tables (`dag`, `dag_run`, `task_instance`, `xcom_v1`, `xcom_v2`, `connection`, `variable`, `slot_pool`), normalized schema-only `pg_dump -s` fingerprints, `airflow` object ownership/table privileges, read-only Fernet decryption checks across encrypted metadata (`0` decryption failures without exposing plaintext values), `59` canonical staging file integrity, and full disposable resource cleanup.

### 2.2 Controlled Deployment & Rollback Execution Safeguards

Controlled host upgrade scripts (stored outside the Git repository alongside protected external manifests and backups) enforced the following operational controls:
- **Resumable stage gating & secret-free state**: Tracks `READINESS`, `BACKUP`, `MIGRATE`, and `RECREATE` completion, image/container/volume identities, Compose preimage copy/SHA-256, database metrics, `schema_sha256`, `59`-file staging fingerprint, and `failure_phase` (`PRE_MIGRATION`, `DURING_MIGRATION`, `POST_MIGRATION`, `NONE`) in a DACL-protected external manifest storing zero passwords, tokens, or Fernet keys, requiring explicit interactive `APPROVE_<STAGE>` confirmation before each state-changing stage.
- **DACL isolation without elevated privileges**: Restricts external backup directories, manifest files, and Compose preimage copies using `.NET` `DirectoryInfo`/`FileInfo` `GetAccessControl(AccessControlSections.Access)` and `SetAccessControl` so only the DACL is protected for the current Windows user SID (`FullControl`, inherited rules removed) without requiring `SeSecurityPrivilege`.
- **Quiescence & backup verification**: Stops `airflow-api-server` first to reject external submissions, checks for nonterminal DAG runs/task instances, stops `airflow-scheduler` and `airflow-dag-processor`, verifies zero active `airflow` client sessions in `pg_stat_activity`, verifies Docker VM root free capacity, captures and restore-verifies the quiesced archive against a clean disposable PostgreSQL instance, and isolates disposable password environment variables strictly around container creation.
- **Pre-mutation & pre-recreate checks**: Revalidates live quiesced metadata metrics/schema against the verified backup before `MIGRATE`, verifies Pass 1/Pass 2 idempotence and Fernet decryption, blocks automatic `3.4.0` startup once `DURING_MIGRATION`/`POST_MIGRATION` is entered, and on `RECREATE` (including resumes) verifies candidate image digest, PostgreSQL container/volume identity, `crm-postgres` preservation, canonical staging integrity, valid Compose `3.4.1` config, and migrated DB schema/revisions before starting services (`--no-deps --no-build --pull=never`).
- **Recovery-first rollback & failure handling**: Restores the verified backup into a uniquely named `airflow_recovery_*` database and validates revisions (`b4f1a7d2c903` / `02ca36b0235b`), `ab_user.token_generation=false`, ownership, privileges, and `schema_sha256` before renaming `airflow -> airflow_failed_*` and `airflow_recovery_* -> airflow` (including deterministic resume revalidation if a DB switch is interrupted), re-verifies active `airflow` DB state before recreating `3.4.0` services, restores exact original `docker-compose.yml` bytes, and preserves both primary exceptions and any disposable cleanup failures together.
- **Host execution status**: Controlled deployment to `Airflow 3.4.1` completed prior to documentation closure (`docker-compose.yml` updated to `customer360-airflow:3.4.1-dbt-locked` with live `3.4.1` execution verified via local task logs; failure-path and resume-transition edge cases of the scratch deployment/rollback scripts were verified using an isolated mocked test harness).

---

## 3. Post-Deployment Four-Task `LOCAL_DRY_RUN` DAG Verification

Following the Airflow `3.4.1` upgrade, manual DAG execution `manual__2026-12-18T17:39:51.286631+00:00` of `customer360_batch_pipeline` completed all four tasks cleanly on `2026-12-18T17:40:29Z`:

| Task | Verified Output Summary |
|---|---|
| `preflight` | Validated `mode = LOCAL_DRY_RUN` and `identity_knowledge_cutoff_utc = 2026-12-17T15:24:57.387293Z` |
| `validate_staged_batches` | `status = PLAN_VERIFIED`; `18` batches (`crm=2`, `mobile=10`, `pos=5`, `web=1`), `1,710,000` accepted records, `0` rejected, `copy_operations_planned = 18`, `plan_sha256 = b60bfe0618fecea2b48c627330277ec7b8f0be81d6e064c058c592fab62e6aa1`, `0` warehouse statements executed |
| `parse_transformations` | `status = DBT_PARSE_VERIFIED` using read-only `/opt/customer360/dbt:ro` mount and isolated `/tmp` target/profile; `6` sources, `27` models, `243` registered data tests, `0` executed data tests, `0` warehouse statements |
| `confirm_dry_run` | `status = LOCAL_DRY_RUN_VERIFIED`; `checkpoint_advanced = false`, `publication_performed = false` |

This confirms local orchestration runtime wiring, `:ro` mount compatibility, manifest/storage integrity reconciliation, and dbt registration on Airflow `3.4.1`—not live Snowflake execution or cloud data tests.

---

## 4. Final Automated Regression Results & Skip Explanation

- **Native Windows Host Result**: **`352 passed, 1 skipped, 0 failed`** (`11.06 s` measured on the host Python `3.13.9` Anaconda environment, and matching counts in both clean verification environments).
- **Exact Skipped Test and Reason**:
  - **Test**: `tests/unit/test_warehouse_manifest.py::TestWarehouseManifest::test_symlink_escape_manifest_rejected_before_read` (line `362`).
  - **Actual Skip Reason**: `OS symbolic-link privilege unavailable: [WinError 1314] A required privilege is not held by the client`. Non-elevated Windows accounts without `SeCreateSymbolicLinkPrivilege` cannot invoke `Path.symlink_to(...)`; adjacent unit tests (`test_manifest_outside_root_rejected_before_read` and mocked `Path.resolve` test `test_manifest_resolved_outside_root_rejected_before_read`) in the same suite execute and prove pre-read rejection of out-of-root paths without host elevation.
- **Security Controls Covered in Suite**: Includes `SEC-002` semantic RBAC and Terraform S3/IAM policy assertions (`tests/unit/test_infrastructure_security.py`), `SEC-003` read-only `/opt/customer360/dbt:ro` and `127.0.0.1` loopback Compose checks (`tests/unit/test_local_orchestration.py`), and `SEC-006` pre-read path-containment enforcement (`tests/unit/test_warehouse_manifest.py`).
- **Sandbox Execution Constraint**: Within the restricted agent terminal sandbox, running `pytest` produces `315 passed, 37 failed, 1 skipped` strictly because the sandbox blocks Win32 `os.link` calls (`PermissionError: [WinError 5]`) in `src/utils/storage.py` across staging publisher unit tests and triggers the same `WinError 1314` skip above.

---

## 5. Expected Repository Changes (18 Pre-Closure Paths)

Prior to adding this Step 10.6.4 closure documentation, the uncommitted working tree holds exactly **18** security, dependency, and hardening changes (`13` modified, `5` untracked), with zero credentials, metadata `.dump` backups, temporary deployment manifests, raw data, or private host paths tracked:

| Path | Status | Step | SHA-256 | Purpose |
|---|---|---|---|---|
| `.gitignore` | Modified | 10.6.2 / 10.6.4.E.2 | `E82BF0DF2D54230CB0C6832E33A38B365B85FFC5E4AFDDE137CB61322FBAC494` | Excludes BI exports (`*.csv`, `*manifest.json`) and DB backups (`*.dump`, `*.pgdump`, `*.bak`) |
| `airflow/.dockerignore` | Modified | 10.6.4.E.2 | `396C1D349429628C4A12A310381CFD7E3112D1A709CBBE1A538BC10045679611` | Allows `constraints-3.4.1-py312-override.txt` in image build context |
| `airflow/Dockerfile` | Modified | 10.6.4.E.2 | `4409EA809C2C7556E7FC1161A7C0CA2CE338EA34705BDBB9D116E899B8F4B1C0` | Pinned `3.4.1-python3.12` digest, override constraints, patched provider targets, non-root `pip check` |
| `airflow/constraints-3.4.1-py312-override.txt` | Added | 10.6.4.E.2 | `143A96DCBE40EA6C6998893635581DB528B36E3867C86345C46A57AABBA19C32` | Official `constraints-3.12.txt` with `urllib3==2.8.1` override |
| `airflow/requirements-dbt.lock` | Modified | 10.6.4.E.2 | `AF397F24404ABAB687F45716F962702453756DA799C979D2B085A3BA95B10AD2` | Locked `/home/airflow/dbt-venv` bump `urllib3==2.8.0 -> 2.8.1` |
| `docker-compose.yml` | Modified | 10.6.4 / 10.6.4.E.3 | `7D41FFC288791DAC41CB0F6B47D83710E7F466B20B75B92427EC24044A8B94C0` | Upgraded Airflow image to `3.4.1-dbt-locked` and tightened `/opt/customer360/dbt:ro` (`SEC-003`) |
| `infrastructure/snowflake/06_ownership_creation.sql` | Modified | 10.6.3 | `5FFCC452FD4438B05E80A5DCC79202997268589BBE23B0A2C97312D1D90B0A81` | Removed `RAW` DDL grants from `C360_INGEST` (`SEC-002`) |
| `infrastructure/snowflake/07_storage_integration.sql` | Modified | 10.6.3 | `E0E711652D4B82FEEFBF3F3BE547CC8AE750BC475E66388BE5D7DAC456019E2F` | Added integration `USAGE` grant for `C360_ADMIN` |
| `infrastructure/snowflake/08_raw_tables.sql` | Modified | 10.6.3 | `D0158019DF6B4182A2D580990150C8F49DEE2CE9E37C587A1527235EAAB299CC` | Moved `RAW_*` table ownership to `C360_ADMIN`; granted `SELECT, INSERT` to `C360_INGEST` |
| `infrastructure/snowflake/09_file_formats.sql` | Modified | 10.6.3 | `CAB4CE53F6266752EA8F3C82FE2E2868033EAB0073641DD928E94913AC233CFA` | Moved file format creation to `C360_ADMIN`; granted `USAGE` to `C360_INGEST` |
| `infrastructure/snowflake/10_external_stages.sql` | Modified | 10.6.3 | `168010D319A958AEF6997B75C70228642274948D3D080F188D36839269440C52` | Moved external stage creation to `C360_ADMIN`; granted `USAGE` to `C360_INGEST` |
| `requirements.txt` | Added | 10.6.4 / 10.6.4.C | `E999450A5F26722A72190E2DBA0C7BD79C74F300D467B35C2827708F65B82964` | Direct host runtime pins (`Jinja2==3.1.6`, `psycopg[binary]>=3.2.11,<4`) |
| `requirements-dev.txt` | Added | 10.6.4 | `2C38EC761D67CD20B0BE32CAB9CC1B135BA2D1A2652BECEBD13DFB43E9C1866D` | Direct host dev/test pins (`pytest==8.4.2`, `psutil==7.0.0`) |
| `requirements-windows-py313.lock` | Added | 10.6.4.E.2 | `CDAE4E1CB8C1667728707F2860B628D7203F6253B34EC3AF2F9B78992C514859` | Verified 12-pin Windows Python `3.13.9` lockfile |
| `src/ingestion/warehouse_manifest.py` | Modified | 10.6.4.C | `B76CD262019016EDA76EC9FEF28AD15F3C8CAF04B07FBB1883CB27CE570AE3E8` | Pre-read manifest path resolution & root containment (`SEC-006`) |
| `tests/unit/test_infrastructure_security.py` | Added | 10.6.3 | `30DE3D9A2765436DE90439EB39970AB99EA48379C6DD23CB406D80169647B6CF` | Semantic Snowflake RBAC and Terraform S3/IAM security tests |
| `tests/unit/test_local_orchestration.py` | Modified | 10.6.4 | `46F23FC7C49775F36282F28588A4F026D9CEDE90EE0B0307440D62E9DE81ED38` | Compose read-only mount and `127.0.0.1` loopback test |
| `tests/unit/test_warehouse_manifest.py` | Modified | 10.6.4.C | `07833ABCCD01A9CAE76707D2F5E437E2F41AAD78A6AFFDA44448D310C1039831` | Pre-read path escape, resolved symlink, and platform-gated symlink regression tests |

---

## 6. Remaining Security Limitations, Unresolved Findings, and Cloud Restrictions

1. **Local-dev Airflow authentication (`SEC-001`)**: `SimpleAuthManager` (`admin:admin` username:role) with `simple_auth_manager_passwords.json` remains acceptable only because `airflow-api-server` is bound to `127.0.0.1:8081:8080`, `ALL_ADMINS` is `"false"`, and password files are gitignored/isolated. Replacing with `FabAuthManager` or external OIDC/SSO is mandatory prior to non-localhost exposure.
2. **Snowflake cost controls (`COST-001`)**: Unresolved; `infrastructure/snowflake/01_cost_controls.sql` still specifies `ON 100 PERCENT DO SUSPEND` (without `DO SUSPEND_IMMEDIATE` or query timeouts) and does not cover serverless features via Snowflake Budgets.
3. **S3 bucket versioning & lifecycle / IAM trust activation (`SEC-004`, `SEC-002` runtime)**: `infrastructure/terraform/s3.tf` lacks `aws_s3_bucket_versioning` and `aws_s3_bucket_lifecycle_configuration` even though `iam.tf` grants `s3:GetObjectVersion`. `iam.tf` preserves fail-closed `sts:AssumeRole` `Deny` until authorized provisioning supplies `STORAGE_AWS_IAM_USER_ARN` and `sts:ExternalId`; live Snowflake RBAC grant enforcement remains unexecuted.
4. **Concurrency & non-interactive CRM extraction (`SEC-005`)**: CLI scripts lack OS-level advisory file locking on `crm.json` checkpoints and use interactive `getpass` for CRM passwords; concurrency control currently relies on serialized Airflow scheduling (`max_active_runs=1`, `max_active_tasks=1`).
5. **Cross-platform locks, CI workflows, & vulnerability scanning (`DEP-001`)**: Linux CI dependency locking (`requirements-linux.lock`), `.github/workflows` CI security checks, and automated container/package vulnerability scanning (`Trivy`/`pip-audit`) remain pending (`Step 10.7`). Real OS symlink enforcement (`test_symlink_escape_manifest_rejected_before_read`) requires Windows developer/elevated privileges or Linux CI to execute unskipped. `dbt-snowflake==1.12.6` extra mismatch (`keyring` / `secure-local-storage`) remains unverified offline.
6. **Cloud & data governance restrictions (`INR 0` budget)**: Zero AWS or Snowflake cloud resources have been provisioned (`COPY INTO`, `dbt run`/`build`/`test`, remote S3 integrity, and BI live connectivity remain unverified). Deterministic customer hashes are non-anonymous identifiers, and upstream `REES46` dataset redistribution remains restricted.

---

## 7. Closure Verdict and Next Pending Step

- **Step 10.6.4 Closure Verdict**: **COMPLETE (Local Runtime Hardening & Documentation)**, pending final user review and Git staging/commit decision.
- **Next Pending Step**: Pre-cloud security/cost closure for unresolved `COST-001` (`DO SUSPEND_IMMEDIATE` / timeouts) and `SEC-004` (`s3.tf` versioning/lifecycle), followed by **Step 10.7 — CI/CD Automation & Linux Dependency Locking (`ubuntu-latest` / `requirements-linux.lock`)** before any future authorized cloud provisioning.
