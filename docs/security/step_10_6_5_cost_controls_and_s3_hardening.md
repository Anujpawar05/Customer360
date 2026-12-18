# Customer360 - COST-001 and SEC-004 Cost Control and S3 Hardening

Closure record for **COST-001** (Snowflake resource monitor `SUSPEND_IMMEDIATE` protection and warehouse statement timeouts) and **SEC-004** (AWS S3 bucket versioning and non-destructive lifecycle cleanup), extending [step_10_6_4_dependency_and_runtime_hardening.md](step_10_6_4_dependency_and_runtime_hardening.md) without provisioning cloud resources (`INR 0` cloud spend).

---

## 1. COST-001: Snowflake Resource Monitor and Warehouse Timeouts

### 1.1 Implemented Changes

- **`infrastructure/snowflake/01_cost_controls.sql` (`C360_RM`)**:
  - Updated `TRIGGERS` from `ON 90 PERCENT DO NOTIFY` / `ON 100 PERCENT DO SUSPEND` to:
    - `ON 50 PERCENT DO NOTIFY` (preserved)
    - `ON 75 PERCENT DO NOTIFY` (preserved)
    - `ON 90 PERCENT DO SUSPEND` (graceful suspend before hard cap)
    - `ON 100 PERCENT DO SUSPEND_IMMEDIATE` (hard cap canceling running statements immediately)
  - Preserved `USE ROLE ACCOUNTADMIN`, `CREDIT_QUOTA = 20`, `FREQUENCY = NEVER`, and `START_TIMESTAMP = IMMEDIATELY`.
- **`infrastructure/snowflake/02_warehouse.sql` (`C360_WH`)**:
  - Added `STATEMENT_TIMEOUT_IN_SECONDS = 1800` (`30` minutes) and `STATEMENT_QUEUED_TIMEOUT_IN_SECONDS = 300` (`5` minutes).
  - Preserved `USE ROLE ACCOUNTADMIN`, `WAREHOUSE_TYPE = STANDARD`, `WAREHOUSE_SIZE = XSMALL`, `GENERATION = '1'`, `AUTO_SUSPEND = 60`, `AUTO_RESUME = TRUE`, `INITIALLY_SUSPENDED = TRUE`, `RESOURCE_MONITOR = C360_RM`, `ENABLE_QUERY_ACCELERATION = FALSE`, and all downstream role/ownership grants (`03`–`13`).

### 1.2 Technical Verification & Configuration Justification

- Per Snowflake `CREATE RESOURCE MONITOR` documentation, `DO SUSPEND` lets currently running queries finish before suspending the warehouse, allowing credits to overrun `100%` unless `DO SUSPEND_IMMEDIATE` is present to cancel active statements immediately; Snowflake also supports only one action per percentage threshold, so operator-approved `90% DO SUSPEND` + `100% DO SUSPEND_IMMEDIATE` prevents overshoot above the `20`-credit quota while preserving `50%` and `75%` warnings.
- Per Snowflake `CREATE WAREHOUSE` documentation, omitting `STATEMENT_TIMEOUT_IN_SECONDS` inherits a `172800`-second (`48`-hour) execution default and omitting `STATEMENT_QUEUED_TIMEOUT_IN_SECONDS` inherits `0` (indefinite queue wait). Operator-approved ceilings (`1800` s execution, `300` s queue) bound runaway `COPY INTO` or dbt statements on the `XSMALL` batch warehouse (`max_active_runs = 1`) without prematurely aborting bounded batch loads.

---

## 2. SEC-004: AWS S3 Versioning and Safe Lifecycle Controls

### 2.1 Implemented Changes

- **`infrastructure/terraform/s3.tf`** (`hashicorp/aws` pinned `6.75.0`, Terraform `>= 1.17.2, < 2.0.0`):
  - Added `aws_s3_bucket_versioning.customer360` with `versioning_configuration { status = "Enabled" }` on `aws_s3_bucket.customer360.id`.
  - Added `aws_s3_bucket_lifecycle_configuration.customer360` with explicit `depends_on = [aws_s3_bucket_versioning.customer360]`, rule ID `"abort-incomplete-multipart-uploads"`, `status = "Enabled"`, bucket-wide `filter {}`, and `abort_incomplete_multipart_upload { days_after_initiation = 7 }`.
  - Preserved `force_destroy = false`, all four `aws_s3_bucket_public_access_block` protections, `BucketOwnerEnforced` object ownership, SSE-S3 `AES256` encryption, `DenyInsecureTransport` bucket policy, and existing fail-closed `iam.tf` policies.

### 2.2 Technical Verification & Object Preservation

- Enabling S3 versioning aligns storage behavior with `s3:GetObjectVersion` in `infrastructure/terraform/iam.tf` and protects `raw/`, CRM archives, manifests, and checkpoints against accidental overwrites or deletes.
- Setting `abort_incomplete_multipart_upload { days_after_initiation = 7 }` matches HashiCorp AWS provider lifecycle schema (`v4+` standalone resource with `filter {}`) and cleans up aborted/dangling multipart upload fragments automatically without touching committed objects.
- Zero `expiration`, `noncurrent_version_expiration`, `expired_object_delete_marker`, or `transition` rules are included so raw data, CRM archives, manifests, and checkpoints are never expired silently.

### 2.3 Proposed Retention Policies Pending Future Review

The following retention controls remain intentionally omitted and are proposed for operator review before enabling automated deletion in production:
- **Quarantine prefix retention (`quarantine/`)**: Optional lifecycle expiration (for example, `30`–`90` days after remediation/audit sign-off) once quarantine triage SLAs are defined.
- **Noncurrent object version expiration**: Optional `noncurrent_version_expiration` (for example, `30`–`90` `noncurrent_days` for immutable `raw/` or `manifests/`, or `90`–`365` days for `checkpoints/` / CRM archives) if versioned object churn requires bounded storage growth.
- **S3 Server Access Logging / CloudTrail data events**: Dedicated logging bucket or CloudTrail configuration if audit compliance requires object-read telemetry outside Snowflake `AUDIT` tables.

---

## 3. Local Verification Evidence

Executed locally in the repository workspace with zero cloud provisioning or remote execution (`INR 0` spend):

- **Terraform formatting**: `terraform fmt -check` in `infrastructure/terraform/` exited `0`.
- **Terraform validation**: `terraform validate` in `infrastructure/terraform/` returned `Success! The configuration is valid.` (`exit code 0`, Terraform `v1.17.2`, pinned `hashicorp/aws v6.75.0`).
- **Automated regression tests**: `tests/unit/test_infrastructure_security.py` added `test_snowflake_cost_controls_and_warehouse_timeouts` and `test_terraform_s3_versioning_and_safe_lifecycle_controls`; focused `pytest` across `test_infrastructure_security.py`, `test_local_orchestration.py`, and `test_warehouse_manifest.py` passed **`45 passed, 1 skipped, 0 failed`** (`test_symlink_escape_manifest_rejected_before_read` skipped strictly due to non-elevated Windows `WinError 1314` `OS symbolic-link privilege unavailable`).
- **Diff hygiene**: `git diff --check` exited `0`.

---

## 4. Remaining Cloud-Side Acceptance Requirements

Static SQL/HCL validation does **not** prove live cloud enforcement until authorized provisioning occurs (`Phase 11+`):
- Execute `01_cost_controls.sql` and `02_warehouse.sql` under `ACCOUNTADMIN` and confirm via `SHOW RESOURCE MONITORS` / `SHOW PARAMETERS IN WAREHOUSE C360_WH` (`STATEMENT_TIMEOUT_IN_SECONDS = 1800`, `STATEMENT_QUEUED_TIMEOUT_IN_SECONDS = 300`).
- Configure Snowflake `NOTIFY_USERS` / alert email integration and **Snowflake Budgets** if any serverless features (e.g., Snowpipe Streaming, serverless tasks) are enabled later, since resource monitors govern user-managed virtual warehouses only.
- Execute `terraform plan` / `terraform apply` against an authorized AWS account and verify via AWS CLI/Console that `BucketVersioning` is `Enabled` and the `abort-incomplete-multipart-uploads` (`7`-day) lifecycle rule is active without unexpected expiration rules.
- Replace the fail-closed `Deny` trust policy in `infrastructure/terraform/iam.tf` with the authorized Snowflake `STORAGE_AWS_IAM_USER_ARN` and `sts:ExternalId`, and verify live cross-account reads strictly under `raw/`.

---

## 5. Closure Verdict

- **COST-001**: **RESOLVED IN STATIC SQL & UNIT TESTS; CLOUD-SIDE EXECUTION DEFERRED** (Snowflake runtime `SUSPEND_IMMEDIATE`, `NOTIFY_USERS` delivery, and Serverless Budgets verification remain gated on authorized Snowflake provisioning).
- **SEC-004**: **RESOLVED IN STATIC TERRAFORM & UNIT TESTS; CLOUD-SIDE PROVISIONING DEFERRED** (live S3 versioning, lifecycle verification, access logging/retention policy review, and IAM `ExternalId` trust binding remain gated on authorized AWS provisioning).
