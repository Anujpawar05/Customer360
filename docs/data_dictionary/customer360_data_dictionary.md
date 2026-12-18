# Customer360 — Warehouse Data Dictionary

Full layer-by-layer data dictionary for the Customer360 platform covering source discovery inputs and all six target Snowflake schemas (`RAW`, `STAGING`, `INTEGRATION`, `CORE`, `MARTS`, and `AUDIT`).

| Scope Category | Current Status |
|---|---|
| **Locally verified implementation** | All `4` ingestion contracts (`web`, `crm`, `pos`, `mobile`), `6` registered dbt sources, `27` dbt models (`4` STAGING, `12` INTEGRATION, `8` CORE, `3` MARTS), and `243` registered dbt tests (`195` YAML + `48` singular SQL tests) parsed offline and tested locally via Jinja2/SQLite fixtures and Airflow `LOCAL_DRY_RUN`. |
| **Synthetic demonstrations** | Synthetic CRM (`200K` baseline + incremental rows), POS (`500K` lines), Mobile (`1M` events), `415`-identity held-out SQLite accuracy fixture, and SQLite/PBIX dashboard export (`demo_customer.csv`). |
| **Cloud-deferred execution** | Live Snowflake execution (`COPY INTO`, `MERGE`, `dbt run`/`build`/`test`), AWS S3 bucket deployment, and live Snowflake Power BI connectivity remain deferred (`INR 0`). |
| **V2 streaming** | Real-time streaming ingestion and online feature serving remain out of V1 batch scope. |

---

## 1. Source Register & Discovery Contracts (Phase 01 Baseline)

### 1.1 Source Register

| Source | Format | Natural Grain | V1 Scale / Committed Staging | Local Verification Status |
|---|---|---|---|---|
| **REES46 October 2019** (`web`) | CSV | One recorded event occurrence per row | `10,000` events committed in canonical `local_staging`; `10,000,000` rows benchmarked locally | Source profiled (`42,448,764` rows; `5,668,612,855` bytes); ingested & replay-verified locally |
| **CRM** (`crm`) | PostgreSQL -> CSV.GZ | One synthetic customer profile version row | `100,000` baseline + `100,000` incremental rows (`200,000` staged across `2` batches) | Generated, extracted via PostgreSQL keyset lookback, and replay-verified locally |
| **Offline POS** (`pos`) | CSV | One synthetic transaction line item | `500,000` rows (`5` batches) | Generated, validated, and replay-verified locally |
| **Mobile** (`mobile`) | JSONL -> VARIANT CSV.GZ | One synthetic application event | `1,000,000` rows (`10` batches) | Generated, validated, and replay-verified locally |

Real source: `rees46/2019-Oct.csv`. Provider: https://rees46.com/en/datasets ; distribution: https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store. Local inspection completed; cloud processing and redistribution permission unresolved. Do not upload the raw file to cloud or GitHub until appropriate permission is established. Synthetic sources (`crm`, `pos`, `mobile`) use `.invalid` artificial domains and simulated IDs only.

### 1.2 Phase 01 Source Profiling Record (Unmodified Discovery Evidence)

- **REES46 `2019-Oct.csv` full structural scan (`119.34 s`, non-ELT scan)**: `42,448,764` records; `0` malformed row widths; `view 40,779,399`, `cart 926,516`, `purchase 742,849`; missing `category_code 13,515,609`, `brand 6,113,008`, `user_session 2` (both `cart`); invalid timestamp/date-month/ID-digit/finite-price and negative price counts all `0`; zero prices `68,673` (`view 68,523`, `cart 150`, `purchase 0`); invalid nonblank session formats `0`; consecutive identical row repeats `6,497`. Purchase event `price` is not proven order revenue; no unique source event ID exists natively (necessitating `source_occurrence_key`).
- **Logical Source Attributes**:
  - **Web**: `event_time`, `event_type`, `product_id`, `category_id`, `category_code` (nullable), `brand` (nullable), `price`, `user_id`, `user_session` (nullable).
  - **Synthetic CRM**: `crm_customer_id`, `web_user_id` (nullable), `customer_name`, `email` (nullable `@example.invalid`), `city` (nullable), `loyalty_id` (nullable), `loyalty_tier` (nullable), `created_at`, `updated_at`.
  - **Synthetic POS**: `transaction_id`, `line_id`, `pos_customer_id`, `loyalty_id` (nullable), `store_id`, `product_id`, `quantity`, `unit_price`, `transaction_time`.
  - **Synthetic Mobile**: `event_id`, `app_user_id`, `email` (nullable), `session_id`, `event_type`, `product_id`, `price`, `device_type` (`Android`/`iOS`), `event_time`.

---

## 2. `RAW` Layer (`CUSTOMER360.RAW`)

Defined in [08_raw_tables.sql](../../infrastructure/snowflake/08_raw_tables.sql), [09_file_formats.sql](../../infrastructure/snowflake/09_file_formats.sql), and [11_copy_into.sql](../../infrastructure/snowflake/11_copy_into.sql). All business columns land as `VARCHAR` (or `VARIANT` for mobile) alongside typed ingestion lineage and Snowflake stage metadata (`METADATA$FILENAME`, `METADATA$FILE_ROW_NUMBER`, `METADATA$START_SCAN_TIME`).

| Table (dbt Source) | Format | Columns | Grain | Lineage / Ingestion Columns |
|---|---|---:|---|---|
| `RAW_WEB_EVENTS` (`raw.web_events`) | `FF_WEB_CSV` (UTF-8, GZIP, empty preserved) | `21` | One staged web event row (`source_occurrence_key`) | `source_system`, `is_synthetic` (`BOOLEAN`), `contract_version`, `batch_id` (`VARCHAR(64)`), `source_locator`, `source_occurrence_key` (`VARCHAR(64)`), `source_file_sha256` (`VARCHAR(64)`), `source_record_ordinal` (`NUMBER(19,0)`), `warnings`, `staged_file`, `staged_row_number` (`NUMBER(19,0)`), `ingested_at` (`TIMESTAMP_NTZ(6)`) |
| `RAW_CRM_CUSTOMERS` (`raw.crm_customers`) | `FF_SYNTHETIC_CSV` (UTF-8, GZIP, `\N` -> NULL) | `18` | One extracted CRM version row | `source_system`, `is_synthetic` (`BOOLEAN`), `contract_version`, `batch_id` (`VARCHAR(64)`), `source_locator`, `source_occurrence_key` (`VARCHAR(64)`), `staged_file`, `staged_row_number` (`NUMBER(19,0)`), `ingested_at` (`TIMESTAMP_NTZ(6)`) |
| `RAW_POS_TRANSACTIONS` (`raw.pos_transactions`) | `FF_SYNTHETIC_CSV` | `22` | One staged POS transaction line | Web lineage columns + `business_key` (`VARCHAR(64)`) |
| `RAW_MOBILE_EVENTS` (`raw.mobile_events`) | `FF_SYNTHETIC_CSV` | `14` | One staged mobile JSON payload (`payload VARIANT NOT NULL`) | Web lineage columns + `business_key` (`VARCHAR(64)`); `payload` holds reconstructed mobile JSON attributes |

- **Access & Quality Controls**: `C360_INGEST` holds `SELECT, INSERT`; `C360_TRANSFORM` holds `SELECT`. `COPY INTO` enforces `ON_ERROR = ABORT_STATEMENT`, `FORCE = FALSE`, `PURGE = FALSE`, `LOAD_UNCERTAIN_FILES = FALSE`, paired with local SHA-256 manifest validation before warehouse load.

---

## 3. `STAGING` Layer (`CUSTOMER360.STAGING` / Default Schema)

All `4` staging models are materialized as `view`s over `RAW` tables, normalizing UTC timestamps (`TIMESTAMP_NTZ(6)`), casting integers (`NUMBER(19,0)`) and decimals (`NUMBER(18,2)`), trimming blank strings to `NULL`, extracting JSON fields from `RAW_MOBILE_EVENTS.payload`, and attaching deterministic quality flags.

| Model | Grain & Key Column | Core Typed Business Attributes | Derived Flags & Quality Constraints |
|---|---|---|---|
| `stg_web_events` | One web occurrence; `source_occurrence_key` (`not_null`, `unique`) | `event_time` (`TIMESTAMP_NTZ(6)` UTC), `event_type` (`view`/`cart`/`purchase`), `product_id` (`NUMBER(19,0)`), `category_id` (`NUMBER(19,0)`), `category_code`, `brand`, `price` (`NUMBER(18,2)`), `user_id` (`NUMBER(19,0)`), `user_session` | `is_zero_price` (`BOOLEAN`), `is_missing_session` (`BOOLEAN`); `source_system = 'web'`, `is_synthetic = false`; `assert_raw_staging_reconciliation`, `assert_staging_lineage`, `assert_web_numeric_validity`, `assert_web_quality_flags`, `assert_web_occurrence_conflicts` |
| `stg_crm_customers` | One CRM extraction observation (`source_occurrence_key` `not_null`, `crm_customer_id` `not_null`) | `crm_customer_id`, `web_user_id` (`NUMBER(19,0)` nullable), `customer_name` (`not_null`), `email`, `city`, `loyalty_id`, `loyalty_tier`, `created_at` (`TIMESTAMP_NTZ(6)`), `updated_at` (`TIMESTAMP_NTZ(6)`) | `source_system = 'crm'`, `is_synthetic = true`; `assert_crm_temporal_consistency`, `assert_crm_version_conflicts`, `assert_crm_version_uniqueness`, `assert_raw_staging_reconciliation`, `assert_staging_lineage` |
| `stg_pos_transactions` | One staged POS line (`source_occurrence_key` `not_null`, `unique`; `business_key` `not_null`) | `transaction_id`, `line_id`, `pos_customer_id`, `loyalty_id` (nullable), `store_id`, `product_id` (`NUMBER(19,0)`), `quantity` (`NUMBER(19,0)`), `unit_price` (`NUMBER(18,2)`), `transaction_time` (`TIMESTAMP_NTZ(6)`) | `source_system = 'pos'`, `is_synthetic = true`; `assert_pos_numeric_validity`, `assert_pos_business_conflicts`, `assert_raw_staging_reconciliation`, `assert_staging_lineage` |
| `stg_mobile_events` | One staged mobile event (`source_occurrence_key` `not_null`, `unique`; `business_key` `not_null`) | `event_id`, `app_user_id`, `email` (nullable), `session_id`, `event_type` (`view`/`cart`/`purchase`), `product_id` (`NUMBER(19,0)`), `price` (`NUMBER(18,2)`), `device_type` (`Android`/`iOS`), `event_time` (`TIMESTAMP_NTZ(6)`) | Extracts `payload:<field>` and enforces `is_null_value(payload:email)` safety; `source_system = 'mobile'`, `is_synthetic = true`; `assert_mobile_numeric_validity`, `assert_mobile_business_conflicts`, `assert_raw_staging_reconciliation`, `assert_staging_lineage` |

---

## 4. `INTEGRATION` Layer (`CUSTOMER360.INTEGRATION`)

Contains `12` models: `4` incrementally merged channel tables, `6` restricted identity-resolution views, `1` bitemporal incremental identity bridge, and `1` restricted profile-period view. All incremental models enforce `on_schema_change='fail'` and `full_refresh=false`.

### 4.1 Incrementally Reconciled Channel Tables (`materialized='incremental'`, `merge`)

| Model | Grain & Merge `unique_key` | Behavior & Registered Constraints |
|---|---|---|
| `int_web_events` | One deduplicated web occurrence; `source_occurrence_key` (`not_null`, `unique`) | Uses [incremental_source_records.sql](../../dbt_project/macros/incremental_source_records.sql) over pending batches (`pending_batches.sql`), keeping earliest `ingested_at` (`deduplicate_records.sql`); guarded by `assert_integration_key_reconciliation` and conflict macros |
| `int_crm_versions` | One CRM version snapshot; `[crm_customer_id, updated_at]` | Preserves every distinct `(crm_customer_id, updated_at)` update for historical SCD2 attribution; guarded by `assert_crm_version_uniqueness`, `assert_crm_version_conflicts`, `assert_integration_key_reconciliation` |
| `int_pos_transactions` | One deduplicated POS business line; `business_key` (`not_null`, `unique`) | Retains first-ingested business line (`transaction_id`, `line_id` hash); rejects conflicting payloads across batches (`assert_pos_business_conflicts`, `assert_integration_key_reconciliation`) |
| `int_mobile_events` | One deduplicated mobile business event; `business_key` (`not_null`, `unique`) | Retains first-ingested event (`event_id` hash); rejects conflicting payloads (`assert_mobile_business_conflicts`, `assert_integration_key_reconciliation`) |

### 4.2 Restricted Identity Resolution, Bitemporal Bridge & Profile Views

| Model | Materialization | Grain & Key Columns | Key Logic, Enums & Constraints |
|---|---|---|---|
| `int_identity_evidence` | `view` | `(source_system, source_occurrence_key, evidence_type)` (`evidence_status` in `['VALID', 'MISSING']`) | Emits `web_user_id` (`web`), `loyalty_id` (`pos`), `email` (`mobile`), and all three per `int_crm_versions` row. Lowercases `@example.invalid` emails; nulls missing/invalid tokens. Validated by `assert_identity_evidence_coverage`, `assert_identity_evidence_values` |
| `int_identity_candidates` | `view` | One row per visible activity `(source_system, source_occurrence_key)` at `knowledge_cutoff` | Matches within-type against single active CRM version ownership (`observed_at` in `[valid_from, valid_to)`). `candidate_status` in `['MISSING_EVIDENCE', 'NO_CANDIDATE', 'UNIQUE_CANDIDATE', 'MULTIPLE_CANDIDATES']`. Validated by `assert_identity_candidate_coverage`, `assert_identity_candidate_rules` |
| `int_identity_conflicts` | `view` | `(source_system, source_customer_id, knowledge_cutoff)` earliest conflict boundary (`conflict_from`) | Detects multi-claimant shared tokens, contradictory CRM owners across time, ambiguous CRM owners, and invalid evidence. `conflict_reason` priority: `INVALID_EVIDENCE` > `AMBIGUOUS_CRM` > `CONTRADICTORY_CRM` > `SHARED_TOKEN`. Validated by `assert_identity_conflict_boundaries` |
| `int_identity_decisions` | `view` | One provisional decision per visible occurrence at `knowledge_cutoff` | Classifies `match_status` in `['MATCHED', 'STANDALONE', 'CONFLICT']`; exposes `matched_crm_customer_id` only when `MATCHED`. Validated by `assert_identity_decision_coverage`, `assert_identity_decision_safety` |
| `int_identity_periods` | `view` | Effective `[valid_from, valid_to)` intervals per `(source_system, source_customer_id)` | Merges/splits decisions across token retirement (`TOKEN_RETIRED`), competing CRM token takeover (`CRM_TOKEN_DISPUTE`), and conflict freeze boundaries |
| `int_identity_assignments` | `view` | Proposed customer assignments per `(source_system, source_customer_id, valid_from)` | Splits CRM groups at observed web anchor boundaries; derives canonical `customer_id = sha2('customer:v1:' \|\| anchor, 256)` (`web:` > `crm:` > standalone namespace) and `WEB_ANCHOR` rule |
| `bridge_customer_identity` | `incremental` (`merge`, `unique_key='identity_version_key'`, `merge_update_columns=['known_to']`) | Bitemporal `[valid_from, valid_to)` and `[known_from, known_to)` version (`identity_version_key` PK) | Persists `identity_version_key`, `source_system` (`['web', 'crm', 'pos', 'mobile']`), `source_customer_id`, `customer_id`, `owner_crm_id`, `match_status` (`['MATCHED', 'STANDALONE', 'CONFLICT']`), `match_rule`, `rule_version` (`'1.0'`), `evidence_ref`, `batch_id`, `is_synthetic`. Guards against historical owner changes or dispute release. Validated by `assert_identity_bridge_anchors`, `_coverage`, `_intervals`, `_reconciliation` |
| `int_customer_profile_periods` | `view` | Effective profile slice per `(customer_id, valid_from)` at `knowledge_cutoff` | Joins open `bridge_customer_identity` rows (`known_from <= K < known_to`) with synthetic `int_crm_versions` attributes (`customer_name`, `city`, `loyalty_tier`); excludes emails and loyalty IDs. Validated by `assert_customer_profile_provenance`, `assert_customer_profile_reconciliation` |

---

## 5. `CORE` Layer (`CUSTOMER360.CORE`)

All `8` CORE models (`5` dimensions, `3` facts) are materialized as `table`s in `CUSTOMER360.CORE`.

### 5.1 Dimensions

| Model & Grain | Column | Data Type | Nullable / Role | Constraints & Description |
|---|---|---|---|---|
| **`dim_channel`** (One source channel) | `channel_sk` | `VARCHAR(64)` | `NOT NULL`, PK | Deterministic `sha2('channel:' \|\| channel_name, 256)` (`unique`) |
| | `channel_name` | `VARCHAR` | `NOT NULL`, NK | Accepted: `'web'`, `'mobile'`, `'pos'`, `'crm'`, `'unknown'` (`unique`) |
| **`dim_date`** (One UTC calendar day + unknown) | `date_key` | `NUMBER(8,0)` | `NOT NULL`, PK | `YYYYMMDD` integer or `0` for unknown (`unique`) |
| | `full_date` | `DATE` | Nullable (unknown) | Calendar date (`unique`) |
| | `calendar_year`, `calendar_quarter`, `calendar_month`, `day_of_month`, `day_of_week`, `iso_week`, `iso_week_year`, `is_weekend` | `NUMBER` / `BOOLEAN` | Nullable (unknown) | `calendar_quarter` in `[1..4]`, `day_of_week` ISO `[1..7]`; validated by `assert_date_dimension_coverage` |
| **`dim_store`** (One synthetic POS store + unknown) | `store_sk` | `VARCHAR(64)` | `NOT NULL`, PK | `sha2('pos:store:' \|\| store_id, 256)` or `sha2('unknown:store', 256)` (`unique`) |
| | `store_id` | `VARCHAR` | Nullable (unknown), NK | Source store code (`unique`), e.g., `20` distinct synthetic stores |
| | `is_synthetic` | `BOOLEAN` | Nullable (unknown) | `true` for synthetic stores; validated by `assert_store_dimension_coverage` |
| **`dim_product`** (One consolidated product + unknown) | `product_sk` | `VARCHAR(64)` | `NOT NULL`, PK | `sha2('product:' \|\| product_id::varchar, 256)` or `sha2('unknown:product', 256)` (`unique`) |
| | `product_id` | `NUMBER(19,0)` | Nullable (unknown), NK | Distinct product ID across channels (`unique`) |
| | `category_id` | `NUMBER(19,0)` | Nullable | Enriched from web catalog when available |
| | `category_code`, `brand` | `VARCHAR` | Nullable | Web catalog attributes ranked by completeness, recency, and occurrence key |
| | `attribute_source` | `VARCHAR` | Nullable | `'web'` when enriched, else `null`; validated by `assert_product_dimension_coverage`, `assert_product_attribute_provenance` |
| **`dim_customer`** (SCD Type 2 version at pinned cutoff) | `customer_sk` | `VARCHAR(64)` | `NOT NULL`, PK | `sha2('customer-version:v1:' \|\| customer_id \|\| ':' \|\| valid_from_micros, 256)` or `sha2('unknown:customer', 256)` (`unique`) |
| | `customer_id` | `VARCHAR(64)` | `NOT NULL`, Durable ID | Canonical anchor hash (`not_null`) |
| | `anchor_source` | `VARCHAR` | `NOT NULL` | Accepted: `'web'`, `'crm'`, `'pos'`, `'mobile'`, `'unknown'` |
| | `anchor_is_synthetic` | `BOOLEAN` | Nullable (unknown) | Preserves whether anchor originates from REES46 (`false`) or synthetic source (`true`) |
| | `crm_customer_id`, `customer_name`, `city`, `loyalty_tier`, `profile_source`, `is_synthetic_profile` | `VARCHAR` / `BOOLEAN` | Nullable | Coalesced CRM profile enrichment (`profile_source = 'crm'`, `is_synthetic_profile = true` when populated) |
| | `valid_from`, `valid_to` | `TIMESTAMP_NTZ(6)` | Nullable (unknown / open end) | Half-open UTC effective interval `[valid_from, valid_to)`; `valid_to is null` means open |
| | `is_current`, `is_unknown` | `BOOLEAN` | `NOT NULL` | `is_current = (valid_to is null)`; validated by `assert_customer_dimension_coverage`, `assert_customer_dimension_intervals` |
| | `knowledge_cutoff` | `TIMESTAMP_NTZ(6)` | `NOT NULL` | Operational UTC cutoff used to reconstruct the dimension |

### 5.2 Facts

All three facts are verified by `assert_activity_fact_dimensions` and `assert_activity_fact_reconciliation`, plus `assert_session_eligibility` and `assert_session_reconciliation` for sessions.

| Fact Model & Grain | Column | Data Type | Key / Role & Semantics |
|---|---|---|---|
| **`fact_events`** (One accepted web or mobile occurrence) | `event_key` | `VARCHAR(64)` | PK (`source_occurrence_key`, `not_null`, `unique`) |
| | `customer_sk`, `product_sk`, `channel_sk`, `date_key` | `VARCHAR(64)` / `NUMBER(8,0)` | FKs (`not_null`) to `dim_customer` (as-of `event_time`), `dim_product`, `dim_channel`, `dim_date` |
| | `customer_id`, `source_system`, `source_customer_id`, `identity_status`, `product_id` | `VARCHAR` / `NUMBER(19,0)` | Resolved identity status (`MATCHED`, `STANDALONE`, `CONFLICT`, `UNRESOLVED`) and natural identifiers |
| | `source_session_id`, `session_key`, `session_status` | `VARCHAR` / `VARCHAR(64)` | `session_status` in `['VALID_SESSION', 'MISSING_SESSION', 'AMBIGUOUS_SESSION']`; `session_key` populated only when `VALID_SESSION` |
| | `event_time`, `ingested_at`, `knowledge_cutoff` | `TIMESTAMP_NTZ(6)` | Business occurrence time, warehouse ingestion time, and build cutoff |
| | `event_type`, `event_price`, `event_count`, `is_zero_price` | `VARCHAR`, `NUMBER(18,2)`, `NUMBER`, `BOOLEAN` | `event_type` in `['view', 'cart', 'purchase']`; `event_count = 1`; `event_price` is NOT order revenue |
| | `source_occurrence_key`, `batch_id`, `contract_version`, `source_locator`, `source_file_sha256`, `source_record_ordinal`, `is_synthetic` | Mixed | Full lineage back to staged object (`is_synthetic`: `false` web / `true` mobile) |
| **`fact_transactions`** (One synthetic POS line item) | `transaction_line_key` | `VARCHAR(64)` | PK (`business_key`, `not_null`, `unique`) |
| | `customer_sk`, `product_sk`, `store_sk`, `channel_sk`, `date_key` | `VARCHAR(64)` / `NUMBER(8,0)` | FKs (`not_null`) resolving customer as-of `transaction_time`, product, store, channel, and UTC date |
| | `transaction_id`, `line_id`, `source_occurrence_key`, `source_system`, `source_customer_id`, `customer_id`, `identity_status`, `product_id`, `store_id` | Mixed | Source POS keys and attribution metadata |
| | `transaction_time`, `quantity`, `unit_price`, `line_amount` | `TIMESTAMP_NTZ(6)`, `NUMBER(19,0)`, `NUMBER(18,2)`, `NUMBER(38,2)` | `line_amount = quantity * unit_price` synthetic currency (not combined with web/mobile `event_price`) |
| | `batch_id`, `contract_version`, `source_locator`, `source_file_sha256`, `source_record_ordinal`, `is_synthetic`, `ingested_at`, `knowledge_cutoff` | Mixed | Lineage & cutoff (`is_synthetic = true`) |
| **`fact_sessions`** (One `VALID_SESSION` aggregate) | `session_key` | `VARCHAR(64)` | PK (`sha2('session:v1:' \|\| source_system \|\| ':' \|\| source_session_id, 256)`, `not_null`, `unique`) |
| | `first_event_key` | `VARCHAR(64)` | FK -> `fact_events(event_key)` (`not_null`, earliest event by `(event_time, event_key)`) |
| | `customer_sk`, `channel_sk`, `date_key` | `VARCHAR(64)` / `NUMBER(8,0)` | FKs (`not_null`) from earliest observed event; `date_key` = UTC start day |
| | `source_system`, `source_session_id`, `source_customer_id`, `customer_id`, `identity_status` | Mixed | Session attribution metadata |
| | `session_start`, `session_end`, `latest_ingested_at`, `knowledge_cutoff` | `TIMESTAMP_NTZ(6)` | Min/max `event_time` and max `ingested_at` across session events |
| | `event_count`, `view_count`, `cart_count`, `purchase_count`, `observed_duration_seconds` | `NUMBER` / `NUMBER(38,6)` | Observed elapsed seconds (`datediff('microsecond', session_start, session_end) / 1000000.0`) |
| | `first_event_batch_id`, `is_synthetic` | `VARCHAR(64)` / `BOOLEAN` | Provenance from first observed session event |

---

## 6. `MARTS` Layer (`CUSTOMER360.MARTS`)

All `3` marts are single-cutoff candidate tables rebuilt at `identity_knowledge_cutoff_utc`. Mandatory error-level tests reconcile each mart back to `CORE` (`assert_customer_360_*`, `assert_customer_segment_*`, `assert_customer_feature_*`) and across marts (`assert_mart_cohort_consistency`).

| Mart & Schema File | Grain & Keys | Columns & Types | Rules & Caveats |
|---|---|---|---|
| **`mart_customer_360`** ([_customer_360.yml](../../dbt_project/models/marts/_customer_360.yml)) | One row per known/activity-bearing `customer_id` (PK) at cutoff `K` (`25` columns) | `customer_id` (`VARCHAR(64)`), `knowledge_cutoff` (`TIMESTAMP_NTZ(6)`), `is_unknown` (`BOOLEAN`), `customer_status` (`CURRENT` / `HISTORICAL_ACTIVITY` / `UNKNOWN`), `anchor_source`, `anchor_is_synthetic`, `city`, `loyalty_tier`, `profile_source`, `is_synthetic_profile`, `web_{event,view,cart,purchase,session}_count`, `mobile_{event,view,cart,purchase,session}_count`, `pos_line_count`, `pos_transaction_count`, `pos_units` (`NUMBER`), `synthetic_pos_amount` (`NUMBER(38,2)`), `last_activity_at` (`TIMESTAMP_NTZ(6)`) | Excludes names, emails, loyalty IDs, CRM IDs, and source customer IDs. `pos_transaction_count` is distinct within customer and must not be summed globally; purchase event counts are not confirmed orders. |
| **`mart_customer_segments`** ([_customer_segments.yml](../../dbt_project/models/marts/_customer_segments.yml)) | One row per non-unknown `customer_id` (PK) at cutoff `K` (`18` columns) | `customer_id`, `knowledge_cutoff`, `customer_status`, `web_event_count`, `mobile_event_count`, `digital_cart_event_count`, `digital_purchase_event_count`, `pos_line_count`, `pos_transaction_count`, `synthetic_pos_amount`, `last_activity_at`, `observation_reference_at`, `last_pos_at`, `activity_recency_days`, `pos_recency_days`, `active_channel_count`, `segment_rule_version` (`'1.0'`), `primary_segment` | `primary_segment` accepted values: `HISTORICAL_ACTIVITY`, `NO_OBSERVED_ACTIVITY`, `OMNICHANNEL`, `POS_REPEAT`, `POS_SINGLE`, `DIGITAL_PURCHASE_EVENT`, `DIGITAL_CART`, `DIGITAL_BROWSE`. Recency is relative to cohort `max(last_activity_at)`, not wall-clock today. |
| **`mart_customer_features`** ([_customer_features.yml](../../dbt_project/models/marts/_customer_features.yml)) | One row per current non-unknown `customer_id` at explicit `K`; PK `feature_key`, unique `customer_id` (`54` columns) | `feature_key` (`VARCHAR(64)`), `customer_id` (`VARCHAR(64)`), `feature_cutoff` (`TIMESTAMP_NTZ(6)`), `knowledge_cutoff` (`TIMESTAMP_NTZ(6)`), `availability_basis` (`'ACTUAL_INGESTION'`), `feature_version` (`'1.0'`); windowed counts for `_7d`, `_30d`, `_lifetime` across `web_{event,view,cart,purchase,session}`, `mobile_{event,view,cart,purchase,session}`, `pos_{line,transaction,units}`, `synthetic_pos_amount` (`NUMBER(38,2)`); `last_event_at`, `last_pos_at`, `last_activity_at`, `latest_activity_ingested_at`, `activity_recency_days`, `pos_recency_days` | Requires explicit `identity_knowledge_cutoff_utc`. Includes only business timestamps strictly `< K` and `ingested_at <= K`. Re-evaluates strictly pre-cutoff `VALID_SESSION` ownership directly from `fact_events`. |

- **Power BI Synthetic Demonstration Artifact (`demo_customer.csv`)**: The offline Power BI demonstration generated by [generate_demo.py](../../dashboards/power_bi/generate_demo.py) exports the three candidate SQL models above on a `600`-customer SQLite synthetic cohort and builds a single flat import CSV (`demo_customer.csv`, excluding `UNKNOWN`) for local Power BI Desktop visualization only.

---

## 7. `AUDIT` Layer (`CUSTOMER360.AUDIT`)

Defined in [12_ingestion_audit.sql](../../infrastructure/snowflake/12_ingestion_audit.sql) and [13_downstream_batch_audit.sql](../../infrastructure/snowflake/13_downstream_batch_audit.sql) to guarantee replay safety, batch lineage reconciliation, and fail-closed downstream progression.

| Audit Table (dbt Source) | Primary Key & Roles | Columns & Data Types | Purpose & Constraints |
|---|---|---|---|
| `INGESTION_BATCH_AUDIT` (`audit.ingestion_batch_audit`) | PK: `(source_system, batch_id)`; `C360_INGEST` (`SELECT, INSERT`), `C360_TRANSFORM` (`SELECT`) | `source_system` (`VARCHAR`), `batch_id` (`VARCHAR(64)`), `contract_version` (`VARCHAR`), `target_table` (`VARCHAR`), `object_key` (`VARCHAR`), `object_sha256` (`VARCHAR(64)`), `object_size_bytes` (`NUMBER(19,0)`), `expected_records` (`NUMBER(19,0)`), `loaded_records` (`NUMBER(19,0)`), `rejected_records` (`NUMBER(19,0)`), `load_status` (`VARCHAR`), `copy_query_id` (`VARCHAR` nullable), `completed_at` (`TIMESTAMP_NTZ(6)`) | Records committed `COPY INTO` loads and expected/loaded/rejected reconciliation; checked by `assert_ingestion_audit_reconciliation` |
| `DOWNSTREAM_BATCH_AUDIT` (`audit.downstream_batch_audit`) | PK: `(source_system, batch_id)`; `C360_TRANSFORM` (`SELECT`), `C360_PUBLISH` (`SELECT, INSERT`) | `source_system` (`VARCHAR`), `batch_id` (`VARCHAR(64)`), `publication_id` (`VARCHAR(64)`), `contract_version` (`VARCHAR`), `object_sha256` (`VARCHAR(64)`), `processed_records` (`NUMBER(19,0)`), `completed_at` (`TIMESTAMP_NTZ(6)`) | Tracks downstream dbt publication ledger (`PENDING`, `PROCESSED`, `BLOCK_DUPLICATE`, `BLOCK_ORPHAN`, `BLOCK_INVALID`, `BLOCK_CONFLICT`); checked by `assert_downstream_batch_state` |
