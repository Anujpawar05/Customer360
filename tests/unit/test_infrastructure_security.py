"""Semantic static checks for Snowflake RBAC least privilege and Terraform S3/IAM controls."""
from collections import defaultdict
import json
from pathlib import Path
import re
import unittest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SNOWFLAKE_DIR = PROJECT_ROOT / "infrastructure" / "snowflake"
TERRAFORM_DIR = PROJECT_ROOT / "infrastructure" / "terraform"


def _strip_sql_comments(sql):
    return "\n".join(
        line for line in sql.splitlines()
        if not line.lstrip().startswith("--")
    )


def _qualify(name, db, schema):
    parts = [p.strip().upper() for p in name.split(".")]
    if len(parts) == 3:
        return ".".join(parts)
    if len(parts) == 2:
        return f"{db}.{parts[0]}.{parts[1]}" if db else f"{parts[0]}.{parts[1]}"
    if len(parts) == 1 and db and schema:
        return f"{db}.{schema}.{parts[0]}"
    return parts[0]


def _collect_snowflake_state():
    """Replay ordered DDL statements semantically to map object ownership and role grants."""
    role = None
    db = None
    schema = None
    owners = {}
    role_parents = defaultdict(set)
    grants = defaultdict(lambda: defaultdict(set))

    for sql_file in sorted(SNOWFLAKE_DIR.glob("[0-9][0-9]_*.sql")):
        cleaned = _strip_sql_comments(sql_file.read_text(encoding="utf-8-sig"))
        for stmt in (s.strip() for s in cleaned.split(";") if s.strip()):
            upper = " ".join(stmt.split()).upper()

            if upper.startswith("USE ROLE "):
                role = upper.split()[2]
            elif upper.startswith("USE DATABASE "):
                db = upper.split()[2]
            elif upper.startswith("USE SCHEMA "):
                schema = upper.split()[2]
            elif m := re.match(r"CREATE (?:OR REPLACE )?(TABLE|STAGE|FILE FORMAT|STORAGE INTEGRATION) (?:IF NOT EXISTS )?([A-Z0-9_.]+)", upper):
                kind, name = m.groups()
                qname = name if kind == "STORAGE INTEGRATION" else _qualify(name, db, schema)
                owners[(kind, qname)] = role
            elif m := re.match(r"GRANT ROLE ([A-Z0-9_]+) TO ROLE ([A-Z0-9_]+)$", upper):
                child, parent = m.groups()
                role_parents[parent].add(child)
            elif m := re.match(r"GRANT OWNERSHIP ON (DATABASE|WAREHOUSE|SCHEMA|TABLE|STAGE|FILE FORMAT) ([A-Z0-9_.]+) TO ROLE ([A-Z0-9_]+)", upper):
                kind, name, target_role = m.groups()
                qname = _qualify(name, db, schema) if kind == "TABLE" else name
                owners[(kind, qname)] = target_role
            elif m := re.match(r"GRANT (.+?) ON (DATABASE|WAREHOUSE|SCHEMA|TABLE|STAGE|FILE FORMAT|INTEGRATION) ([A-Z0-9_.]+) TO ROLE ([A-Z0-9_]+)$", upper):
                privs_str, kind, name, target_role = m.groups()
                qname = _qualify(name, db, schema) if kind in {"TABLE", "STAGE", "FILE FORMAT"} else name
                for priv in privs_str.split(","):
                    grants[target_role][(kind, qname)].add(priv.strip())

    return owners, role_parents, grants


def _extract_hcl_json_policy(hcl_text, resource_name):
    marker = f'resource "{resource_name}"'
    start = hcl_text.index(marker)
    block = hcl_text[start:]
    m = re.search(r"jsonencode\((\{.*?\})\)", block, flags=re.DOTALL)
    if not m:
        raise AssertionError(f"Missing jsonencode policy in {resource_name}")
    body = m.group(1)
    # Convert HCL object syntax (`key =`, quoted-key `=`, omitted line commas) to JSON.
    body = body.replace("${aws_s3_bucket.customer360.arn}", "arn:aws:s3:::BUCKET")
    body = body.replace("aws_s3_bucket.customer360.arn", '"arn:aws:s3:::BUCKET"')
    body = re.sub(r'(\n\s*)"([^"]+)"\s*=', r'\1"\2":', body)
    body = re.sub(r"(\n\s*)([A-Za-z_][A-Za-z0-9_]*)\s*=", r'\1"\2":', body)
    lines = body.splitlines()
    for i in range(len(lines) - 1):
        cur = lines[i].rstrip()
        nxt = lines[i + 1].lstrip()
        if (
            cur
            and not cur.endswith((",", "{", "["))
            and not nxt.startswith(("}", "]"))
        ):
            lines[i] = cur + ","
    return json.loads("\n".join(lines))


class TestInfrastructureSecurity(unittest.TestCase):

    def test_snowflake_raw_ownership_and_ingest_least_privilege(self):
        owners, role_parents, grants = _collect_snowflake_state()

        raw_tables = [
            "CUSTOMER360.RAW.RAW_WEB_EVENTS",
            "CUSTOMER360.RAW.RAW_CRM_CUSTOMERS",
            "CUSTOMER360.RAW.RAW_POS_TRANSACTIONS",
            "CUSTOMER360.RAW.RAW_MOBILE_EVENTS",
        ]
        raw_formats = [
            "CUSTOMER360.RAW.FF_WEB_CSV",
            "CUSTOMER360.RAW.FF_SYNTHETIC_CSV",
        ]
        raw_stages = [
            "CUSTOMER360.RAW.STG_WEB",
            "CUSTOMER360.RAW.STG_CRM",
            "CUSTOMER360.RAW.STG_POS",
            "CUSTOMER360.RAW.STG_MOBILE",
        ]

        # Administrative ownership required on all RAW and AUDIT objects.
        for tbl in raw_tables:
            self.assertEqual(owners[("TABLE", tbl)], "C360_ADMIN")
        for fmt in raw_formats:
            self.assertEqual(owners[("FILE FORMAT", fmt)], "C360_ADMIN")
        for stg in raw_stages:
            self.assertEqual(owners[("STAGE", stg)], "C360_ADMIN")
        self.assertEqual(owners[("TABLE", "CUSTOMER360.AUDIT.INGESTION_BATCH_AUDIT")], "C360_ADMIN")
        self.assertEqual(owners[("TABLE", "CUSTOMER360.AUDIT.DOWNSTREAM_BATCH_AUDIT")], "C360_ADMIN")

        # C360_INGEST must NOT possess schema DDL or destructive privileges in RAW.
        ingest_schema_privs = grants["C360_INGEST"][("SCHEMA", "CUSTOMER360.RAW")]
        self.assertEqual(ingest_schema_privs, {"USAGE"})
        self.assertFalse({"CREATE TABLE", "CREATE STAGE", "CREATE FILE FORMAT"} & ingest_schema_privs)

        # C360_INGEST holds only minimal COPY INTO + reconciliation grants.
        for tbl in raw_tables:
            self.assertEqual(grants["C360_INGEST"][("TABLE", tbl)], {"SELECT", "INSERT"})
            self.assertEqual(grants["C360_TRANSFORM"][("TABLE", tbl)], {"SELECT"})
        for fmt in raw_formats:
            self.assertEqual(grants["C360_INGEST"][("FILE FORMAT", fmt)], {"USAGE"})
        for stg in raw_stages:
            self.assertEqual(grants["C360_INGEST"][("STAGE", stg)], {"USAGE"})

        self.assertEqual(grants["C360_INGEST"][("INTEGRATION", "C360_S3_INT")], {"USAGE"})
        self.assertEqual(grants["C360_ADMIN"][("INTEGRATION", "C360_S3_INT")], {"USAGE"})
        self.assertEqual(
            grants["C360_INGEST"][("TABLE", "CUSTOMER360.AUDIT.INGESTION_BATCH_AUDIT")],
            {"SELECT", "INSERT"},
        )

        # Operational roles must remain isolated from each other and roll up only to C360_ADMIN.
        operational = {"C360_INGEST", "C360_TRANSFORM", "C360_PUBLISH", "C360_ANALYST"}
        self.assertEqual(role_parents["C360_ADMIN"], operational)
        for op in operational:
            self.assertEqual(role_parents[op], set())
        self.assertEqual(set(grants["C360_ANALYST"]), {
            ("DATABASE", "CUSTOMER360"),
            ("WAREHOUSE", "C360_WH"),
            ("SCHEMA", "CUSTOMER360.MARTS"),
        })

    def test_snowflake_integration_placeholders_not_activated(self):
        int_sql = (SNOWFLAKE_DIR / "07_storage_integration.sql").read_text(encoding="utf-8")
        stg_sql = (SNOWFLAKE_DIR / "10_external_stages.sql").read_text(encoding="utf-8")
        self.assertIn("<AWS_IAM_ROLE_ARN>", int_sql)
        self.assertIn("'s3://<S3_BUCKET_NAME>/raw/'", int_sql)
        self.assertIn("s3://<S3_BUCKET_NAME>/raw/", stg_sql)

    def test_terraform_s3_and_iam_controls(self):
        s3_hcl = (TERRAFORM_DIR / "s3.tf").read_text(encoding="utf-8")
        iam_hcl = (TERRAFORM_DIR / "iam.tf").read_text(encoding="utf-8")

        for setting in (
            "force_destroy = false",
            "block_public_acls       = true",
            "block_public_policy     = true",
            "ignore_public_acls      = true",
            "restrict_public_buckets = true",
            'object_ownership = "BucketOwnerEnforced"',
            'sse_algorithm = "AES256"',
        ):
            self.assertIn(setting, s3_hcl)

        bucket_policy = _extract_hcl_json_policy(s3_hcl, "aws_s3_bucket_policy")
        deny_tls = bucket_policy["Statement"][0]
        self.assertEqual(deny_tls["Effect"], "Deny")
        self.assertEqual(deny_tls["Condition"]["Bool"]["aws:SecureTransport"], "false")

        iam_policy = _extract_hcl_json_policy(iam_hcl, "aws_iam_policy")
        allowed_actions = []
        for stmt in iam_policy["Statement"]:
            self.assertEqual(stmt["Effect"], "Allow")
            actions = stmt["Action"] if isinstance(stmt["Action"], list) else [stmt["Action"]]
            allowed_actions.extend(actions)
            if "s3:ListBucket" in actions:
                self.assertEqual(stmt["Condition"]["StringLike"]["s3:prefix"], ["raw/", "raw/*"])
            if "s3:GetObject" in actions:
                self.assertEqual(stmt["Resource"], "arn:aws:s3:::BUCKET/raw/*")
        for forbidden in ("s3:PutObject", "s3:DeleteObject", "s3:*", "*"):
            self.assertNotIn(forbidden, allowed_actions)

        trust_policy = _extract_hcl_json_policy(iam_hcl, "aws_iam_role")
        self.assertEqual(trust_policy["Statement"][0]["Effect"], "Deny")
        self.assertEqual(trust_policy["Statement"][0]["Action"], "sts:AssumeRole")

    def test_snowflake_cost_controls_and_warehouse_timeouts(self):
        rm_sql = " ".join(
            _strip_sql_comments(
                (SNOWFLAKE_DIR / "01_cost_controls.sql").read_text(encoding="utf-8")
            ).split()
        ).upper()
        wh_sql = " ".join(
            _strip_sql_comments(
                (SNOWFLAKE_DIR / "02_warehouse.sql").read_text(encoding="utf-8")
            ).split()
        ).upper()

        for expected in (
            "USE ROLE ACCOUNTADMIN",
            "CREATE RESOURCE MONITOR IF NOT EXISTS C360_RM",
            "CREDIT_QUOTA = 20",
            "FREQUENCY = NEVER",
            "START_TIMESTAMP = IMMEDIATELY",
            "ON 50 PERCENT DO NOTIFY",
            "ON 75 PERCENT DO NOTIFY",
            "ON 90 PERCENT DO SUSPEND",
            "ON 100 PERCENT DO SUSPEND_IMMEDIATE",
        ):
            self.assertIn(expected, rm_sql)
        self.assertNotIn("105 PERCENT", rm_sql)
        self.assertNotIn("110 PERCENT", rm_sql)

        for expected in (
            "USE ROLE ACCOUNTADMIN",
            "CREATE WAREHOUSE IF NOT EXISTS C360_WH",
            "WAREHOUSE_TYPE = STANDARD",
            "WAREHOUSE_SIZE = XSMALL",
            "AUTO_SUSPEND = 60",
            "AUTO_RESUME = TRUE",
            "INITIALLY_SUSPENDED = TRUE",
            "STATEMENT_TIMEOUT_IN_SECONDS = 1800",
            "STATEMENT_QUEUED_TIMEOUT_IN_SECONDS = 300",
            "RESOURCE_MONITOR = C360_RM",
            "ENABLE_QUERY_ACCELERATION = FALSE",
        ):
            self.assertIn(expected, wh_sql)

    def test_terraform_s3_versioning_and_safe_lifecycle_controls(self):
        s3_hcl = (TERRAFORM_DIR / "s3.tf").read_text(encoding="utf-8")
        self.assertRegex(
            s3_hcl,
            r'resource\s+"aws_s3_bucket_versioning"\s+"customer360"\s*\{[\s\S]*?'
            r'bucket\s*=\s*aws_s3_bucket\.customer360\.id[\s\S]*?'
            r'versioning_configuration\s*\{[\s\S]*?status\s*=\s*"Enabled"',
        )
        self.assertRegex(
            s3_hcl,
            r'resource\s+"aws_s3_bucket_lifecycle_configuration"\s+"customer360"\s*\{[\s\S]*?'
            r'depends_on\s*=\s*\[\s*aws_s3_bucket_versioning\.customer360\s*\][\s\S]*?'
            r'bucket\s*=\s*aws_s3_bucket\.customer360\.id[\s\S]*?'
            r'id\s*=\s*"abort-incomplete-multipart-uploads"[\s\S]*?'
            r'status\s*=\s*"Enabled"[\s\S]*?'
            r'filter\s*\{\s*\}[\s\S]*?'
            r'abort_incomplete_multipart_upload\s*\{[\s\S]*?days_after_initiation\s*=\s*7',
        )
        for forbidden_block in (
            "noncurrent_version_expiration",
            "noncurrent_version_transition",
            "expired_object_delete_marker",
            "transition",
        ):
            self.assertNotRegex(s3_hcl, rf"\b{forbidden_block}\b")
        self.assertNotRegex(s3_hcl, r"(?m)^\s*expiration\s*\{")


if __name__ == "__main__":
    unittest.main()
