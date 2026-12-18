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
- **Run #1 Runner Compatibility Fix**: GitHub Actions Run #1 failed `actions/setup-python` (`3.13.9`) on `ubuntu-latest` because Python `3.13.9` toolchain binaries/archives targeted Ubuntu 24.04; `python-validation` and `dependency-audit` were pinned to `runs-on: ubuntu-24.04` while `infrastructure-validation` (which passed) remained unchanged on `ubuntu-latest`. Python `3.13.9`, all lockfiles, security controls, and SHA-pinned actions were preserved.
- **Node.js 20 Deprecation Warnings (Non-Blocking)**: Existing SHA-pinned actions (`actions/checkout` `v4.4.0`, `actions/setup-python` `v5.6.0`, `hashicorp/setup-terraform` `v3.1.2`) execute on GitHub's `node20` runner runtime and emit Node.js 20 deprecation warnings; action SHA upgrades to `node24`-compatible releases remain separate from this fix.
- **Pinned Actions (full 40-char commit SHAs)**:
  - `actions/checkout@11d5960a326750d5838078e36cf38b85af677262` (`v4.4.0`)
  - `actions/setup-python@a26af69be951a213d495a4c3e4e4022e16d87065` (`v5.6.0`)
  - `hashicorp/setup-terraform@b9cd54a3c349d3f38e8881555d616ced269862dd` (`v3.1.2`)
- **Jobs**:
  1. `python-validation`: Installs `requirements-linux.lock` via `--no-deps`, runs `pip check`, validates runtime imports + `psycopg` binary backend, and runs the full `pytest` suite.
  2. `infrastructure-validation`: Checks whitespace (`git diff --check`) across actual changed commit ranges passed via environment variables (no shell expression injection), runs `terraform fmt -check -recursive`, `terraform init -backend=false -lockfile=readonly`, and `terraform validate` (`1.17.2`) against dual-platform `infrastructure/terraform/.terraform.lock.hcl` (`windows_amd64` + `linux_amd64` hashes verified), and runs `docker compose config --quiet` with non-secret placeholder variables.
  3. `dependency-audit`: Installs isolated `requirements-security-tools.lock` via `--no-deps`, runs `pip check`, and executes `pip-audit --no-deps --disable-pip --strict --vulnerability-service pypi` across `requirements-linux.lock`, `requirements-windows-py313.lock`, `requirements-security-tools.lock`, and `airflow/requirements-dbt.lock` with zero `--ignore-vuln` suppressions and zero `continue-on-error`.

---

## 4. Residual Scanning Limitations & Cloud Boundary

1. **Python advisory scope vs. OS/container scanning**: `pip-audit` evaluates Python package metadata against PyPI advisories only. Underlying OS/system packages in `python:3.13.9-slim`, `customer360-airflow:3.4.1-dbt-locked`, and `postgres` containers remain unscanned (no Trivy/Grype OS scan executed).
2. **Version-pin vs. cryptographic wheel-hash locks**: Root/CI lockfiles pin exact package versions rather than `--require-hashes` wheel digests (`pip-audit` warns cleanly on `--no-deps` without hashes).
3. **Full Airflow container inventory**: `.github/workflows/ci.yml` audits `airflow/requirements-dbt.lock` directly without rebuilding the full `apache/airflow:3.4.1-python3.12` container in CI; live Airflow base package inventories should be re-audited locally whenever `airflow/Dockerfile` or `constraints-3.4.1-py312-override.txt` changes.
4. **Cloud provisioning boundary**: CI runs offline static and local unit/integration checks (`INR 0`); no cloud secrets, `terraform apply`, Snowflake queries, or remote deployments are configured.
