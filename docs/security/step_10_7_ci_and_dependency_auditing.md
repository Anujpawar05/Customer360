# Customer360 - Step 10.7 CI Automation, Dependency Locking, and Security Auditing

Closure record for **Step 10.7** covering Linux dependency locking (`requirements-linux.lock`), hardened GitHub Actions CI (`.github/workflows/ci.yml`), multi-platform Terraform lockfile validation, isolated Python security scanning (`requirements-security-tools.lock`), and remediation of `CVE-2025-71176`.

---

## 1. Cross-Platform Dependency Locking and `CVE-2025-71176` Remediation

### 1.1 Updated Dependency Declarations and Lockfiles

- **`requirements-dev.txt`**: Pinned `pytest==9.0.3` (upgraded from `pytest==8.4.2`). Production `requirements.txt`, `airflow/requirements-dbt.lock`, `airflow/constraints-3.4.1-py312-override.txt`, and `airflow/Dockerfile` were left unchanged.
- **`requirements-linux.lock` (`linux/amd64`, Python `3.13.9`)**: Regenerated natively in an isolated `python:3.13.9-slim` virtual environment from `requirements-dev.txt`. Only `pytest` changed (`8.4.2 -> 9.0.3`); all other `9` Linux pins remained identical (`Jinja2==3.1.6`, `MarkupSafe==3.0.4`, `Pygments==2.21.0`, `iniconfig==2.3.1`, `packaging==26.4`, `pluggy==1.7.0`, `psutil==7.0.0`, `psycopg==3.3.10`, `psycopg-binary==3.3.10`).
- **`requirements-windows-py313.lock` (`win_amd64`, Python `3.13.9`)**: Regenerated natively in an isolated temporary Windows Python `3.13.9` virtual environment without modifying the global Anaconda installation. Only `pytest` changed (`8.4.2 -> 9.0.3`); all `11` other Windows pins remained identical (including Windows-only markers `colorama==0.4.6` and `tzdata==2026.6`).
- **`requirements-security-tools.lock` (`linux/amd64`, Python `3.13.9`)**: Isolated `27`-package lock centered on `pip_audit==2.10.1`, kept separate from production and development dependencies.

### 1.2 Clean-Environment Reinstall & Compatibility Verification

Each lockfile was reinstalled into a second clean virtual environment with `--no-deps`, checked via `pip check`, compared via `pip freeze` diff (`0` differences on both OSes), imported directly, and tested across the complete repository test suite:

| Platform / Runtime | Reinstall & `pip check` | Observed `psycopg` Backend | Test Suite Result | Notes |
|---|---|---|---|---|
| Linux AMD64 (`python:3.13.9-slim`, `Python 3.13.9`) | `10` packages (`--no-deps`), `0` broken deps | `psycopg 3.3.10` (`binary`, `libpq 180007`) | **`355 passed`** (`209 subtests passed`, `0` skipped, `0` failed in `22.04 s`) | `test_symlink_escape_manifest_rejected_before_read` passed cleanly (`3.17 s` targeted / included in full run) |
| Windows AMD64 (isolated venv on `Python 3.13.9`) | `12` packages (`--no-deps`), `0` broken deps | `psycopg 3.3.10` (`python`, `libpq 170006`) | **`354 passed, 1 skipped`** (`209 subtests passed`, `0` failed in `13.55 s`) | `test_symlink_escape_manifest_rejected_before_read` skipped strictly due to non-elevated Windows `WinError 1314`; global Anaconda freeze delta `0` |

---

## 2. Advisory Audit Evidence (`pip-audit 2.10.1`)

All scans executed `--no-deps --disable-pip --strict --vulnerability-service pypi` (PyPI advisory API) inside isolated Linux Python `3.13.9` using `requirements-security-tools.lock`:

### 2.1 Pre-Remediation Detection (`pytest==8.4.2`)

Initial scanning detected **`PYSEC-2026-1845`** (aliases `GHSA-6w46-j5rx-g56g` / `CVE-2025-71176`, UNIX `tmpdir` predictable directory handling `/tmp/pytest-of-{user}`, CVSS `6.8` Medium, fixed in `pytest>=9.0.3`) in `requirements-linux.lock` and `requirements-windows-py313.lock` (`exit_code = 1` on both), while `airflow/requirements-dbt.lock` (`65` packages) and the installed `436`-package `pip freeze` of `customer360-airflow:3.4.1-dbt-locked` passed with `0` vulnerabilities (`exit_code = 0`).

### 2.2 Post-Remediation Verification (`pytest==9.0.3`, Executed `2026-12-18T18:17Z`)

| Target | Packages | Skipped | Vulnerabilities | Exit Code |
|---|---:|---:|---:|---:|
| `requirements-linux.lock` | 10 | 0 | 0 | **0** |
| `requirements-windows-py313.lock` | 12 | 0 | 0 | **0** |
| `requirements-security-tools.lock` | 27 | 0 | 0 | **0** |
| `airflow/requirements-dbt.lock` | 65 | 0 | 0 | **0** |

The installed package inventory of `customer360-airflow:3.4.1-dbt-locked` (`436` packages, `0` skipped, `0` vulnerabilities, `exit_code = 0` prior to lockfile-only changes) remains unmodified by the `requirements-dev.txt` test-runner update.

---

## 3. GitHub Actions CI & Terraform Multi-Platform Controls

- **Workflow file**: `.github/workflows/ci.yml` on free-tier eligible public repository (`ubuntu-24.04` for Python jobs, `ubuntu-latest` for `infrastructure-validation`), triggered on `push` (`main`), `pull_request` (`main`), and `workflow_dispatch`, with `concurrency` cancellation, top-level `permissions: {}`, job-level `permissions: { contents: read }`, `timeout-minutes: 10`, and `persist-credentials: false`.
- **Pinned Actions (full 40-char commit SHAs)**:
  - `actions/checkout@11d5960a326750d5838078e36cf38b85af677262` (`v4.4.0`)
  - `actions/setup-python@a26af69be951a213d495a4c3e4e4022e16d87065` (`v5.6.0`)
  - `hashicorp/setup-terraform@b9cd54a3c349d3f38e8881555d616ced269862dd` (`v3.1.2`)
- **Jobs**:
  1. `python-validation`: Installs `requirements-linux.lock` via `--no-deps`, runs `pip check`, validates runtime imports + `psycopg` binary backend, and runs the full `pytest` suite.
  2. `infrastructure-validation`: Checks whitespace (`git diff --check`) across actual changed commit ranges passed via environment variables (no shell expression injection), runs `terraform fmt -check -recursive`, `terraform init -backend=false -lockfile=readonly`, and `terraform validate` (`1.17.2`) against dual-platform `infrastructure/terraform/.terraform.lock.hcl` (`windows_amd64` + `linux_amd64` hashes verified), and runs `docker compose config --quiet` with non-secret placeholder variables.
  3. `dependency-audit`: Installs isolated `requirements-security-tools.lock` via `--no-deps`, runs `pip check`, and executes `pip-audit --no-deps --disable-pip --strict --vulnerability-service pypi` across `requirements-linux.lock`, `requirements-windows-py313.lock`, `requirements-security-tools.lock`, and `airflow/requirements-dbt.lock` with zero `--ignore-vuln` suppressions and zero `continue-on-error`.

### 3.1 GitHub Actions Execution History (Run #1 Resolution & Run #2 Verification)

- **Run #1 (`b4fefc691970aade12b5f8ea96a21b9997bf519d`, `failure`)**: `infrastructure-validation` passed on `ubuntu-latest`, whereas `python-validation` and `dependency-audit` failed in `actions/setup-python` (`3.13.9`) because the requested Python `3.13.9` toolchain targeted Ubuntu 24.04 rather than the rolling `ubuntu-latest` runner image. Pinning `python-validation` and `dependency-audit` cleanly to `runs-on: ubuntu-24.04` (commit `9b6a658`, preserving Python `3.13.9`, SHA pins, security controls, all lockfiles, and `infrastructure-validation` on `ubuntu-latest`) resolved the incompatibility.
- **Run #2 (`9b6a65888ba18929dc4ecef45a8edd1eb3aba532`, `success`)**:
  - **Workflow URL**: `https://github.com/Anujpawar05/End-to-End-Omnichannel-Customer-360-Real-Time-Recommendation-Pipeline/actions/runs/50360184906`
  - **Trigger Timing**: `2026-12-18T18:25:09Z` → `2026-12-18T18:25:43Z` (**`34` seconds** total duration), `conclusion = success`.

| Job | Runner | Timestamps (UTC) | Duration | Conclusion | Verified Steps & Scope | Job URL |
|---|---|---|---:|---|---|---|
| `Python 3.13.9 Validation` (`python-validation`) | `ubuntu-24.04` | `18:25:12Z` → `18:25:38Z` | 26 s | **success** | Checkout, Python `3.13.9`, `--no-deps` install of `requirements-linux.lock` (`10` pins), `pip check`, runtime imports, and full `pytest` step succeeded (matching `355 passed, 209 subtests passed, 0 skipped` verified locally against `requirements-linux.lock`). | [job/155359920281](https://github.com/Anujpawar05/End-to-End-Omnichannel-Customer-360-Real-Time-Recommendation-Pipeline/actions/runs/50360184906/job/155359920281) |
| `Python Dependency Security Audit` (`dependency-audit`) | `ubuntu-24.04` | `18:25:11Z` → `18:25:29Z` | 18 s | **success** | Checkout, Python `3.13.9`, isolated `--no-deps` install of `requirements-security-tools.lock` (`27` pins, `pip-audit 2.10.1`), `pip check`, and strict `pip-audit` across all `4` lockfiles (`10 + 12 + 27 + 65 = 114` dependencies, `0` skipped, `0` vulnerabilities matching local verification) succeeded. | [job/155359920681](https://github.com/Anujpawar05/End-to-End-Omnichannel-Customer-360-Real-Time-Recommendation-Pipeline/actions/runs/50360184906/job/155359920681) |
| `Infrastructure and Config Validation` (`infrastructure-validation`) | `ubuntu-latest` | `18:25:26Z` → `18:25:42Z` | 16 s | **success** | Full-history checkout, changed-commit `git diff --check`, Terraform `1.17.2` `fmt -check -recursive`, `init -backend=false -lockfile=readonly` against dual-platform `.terraform.lock.hcl`, `terraform validate`, and placeholder `docker compose config --quiet` succeeded. | [job/155359920812](https://github.com/Anujpawar05/End-to-End-Omnichannel-Customer-360-Real-Time-Recommendation-Pipeline/actions/runs/50360184906/job/155359920812) |

*(Per-job conclusions, timestamps, annotations, and step statuses were verified directly via the public GitHub REST API; raw unauthenticated step stdout text is gated behind GitHub authentication, so exact suite and package counts are grounded in matching local Linux `requirements-linux.lock` / `pip-audit` verification against commit `9b6a658`.)*

---

## 4. Residual Limitations & Phase 10 Closure

1. **Node.js 20 Action Runtime Maintenance (Non-Blocking Warnings)**: Run #2 emitted `Node.js 20 is deprecated` warning annotations on all three jobs because `actions/checkout` (`v4.4.0`), `actions/setup-python` (`v5.6.0`), and `hashicorp/setup-terraform` (`v3.1.2`) target Node.js 20 (forced onto Node.js 24 by GitHub runners). Upgrading those pinned SHAs to native Node.js 24-compatible major releases remains planned maintenance before GitHub removes Node.js 20 support.
2. **Python Advisory Scope vs. Container OS Vulnerability Scanning**: `pip-audit` audits PyPI Python package metadata only. Underlying Debian OS/system libraries in `python:3.13.9-slim`, `customer360-airflow:3.4.1-dbt-locked`, and `postgres` containers remain unscanned (no Trivy or Grype OS scan executed).
3. **Version-Pin vs. Cryptographic Dependency Hash Enforcement**: `requirements-linux.lock`, `requirements-windows-py313.lock`, `requirements-security-tools.lock`, and `airflow/requirements-dbt.lock` enforce exact package versions (`--no-deps`), not `--require-hashes` wheel SHA-256 digests (`pip-audit` warns on unhashed `--no-deps` lockfiles).
4. **Full Airflow Container Inventory in CI**: `.github/workflows/ci.yml` audits `airflow/requirements-dbt.lock` directly without rebuilding the full `apache/airflow:3.4.1-python3.12` container in CI; the `436`-package installed Airflow inventory should be re-audited locally whenever `airflow/Dockerfile` or `constraints-3.4.1-py312-override.txt` changes.
5. **Cloud Provisioning Boundary (`INR 0`)**: CI runs offline static and local unit/integration checks only; no cloud secrets, `terraform apply`, live Snowflake SQL execution, or remote deployments are configured.

### 4.1 Phase 10 Completion Status and Next Pending Step

- **Step 10.7 Status**: **COMPLETE** (`requirements-linux.lock`, `.github/workflows/ci.yml` verified green on Run #2, `requirements-security-tools.lock`, and `CVE-2025-71176` resolved cleanly).
- **Phase 10 Status**: **COMPLETE locally** across Steps `10.1`–`10.7` (audit, negative data quality hardening, Airflow recovery & replay, pre/post-optimization benchmarking, `SEC-001`..`SEC-006` / `PRIV-001` / `DEP-001` / `COST-001` security & cost controls, and automated CI/auditing), pending user commit/push of this final closure documentation update.
- **Next Pending Roadmap Step**: Authorized cloud provisioning and live cloud execution/verification (**Phase 11+**: Terraform AWS S3/IAM activation, Snowflake RBAC/`COPY INTO`/`dbt run`+`test` execution, and live BI/feature consumption; **Phase 09** streaming remains deferred to V2).
