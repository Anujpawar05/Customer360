# Customer360 — Dimensional Model

## 1. Implementation Scope & Status

This document defines the Customer360 dimensional warehouse architecture implemented in [dbt_project](../../dbt_project/dbt_project.yml) (originating from Phase 02 design revision `1.0.28` and completed across Phases 05–08).

| Scope Category | Current Status | Evidence & Boundaries |
|---|---|---|
| **Locally verified implementation** | Implemented in SQL, YAML, and Python orchestration | `27` dbt models (`4` staging views, `12` integration models, `5` CORE dimensions, `3` CORE facts, `3` MARTS candidate tables) and `243` registered data tests (`195` schema/column tests + `48` singular tests) verified via offline `dbt parse`, Airflow `3.4.1` `LOCAL_DRY_RUN` DAG, and host/CI `pytest` suites using Jinja2 + SQLite execution adapters. |
| **Synthetic demonstrations** | Implemented for local testing and BI showcase | Synthetic CRM (`100K` baseline + `100K` incremental), POS (`500K`), and Mobile (`1M`) staging inputs; held-out `415`-identity SQLite accuracy fixture (`100%` precision, `99.3388%` recall); SQLite/CSV Power BI report (`Customer360_Synthetic_Demo.pbix`, `600` synthetic known customers). |
| **Cloud-deferred execution** | Pending authorized cloud environment | Live Snowflake DDL execution, `COPY INTO`, `MERGE` concurrency, runtime `dbt run` / `dbt build` / `dbt test`, production Power BI Snowflake connectivity, and AWS S3 storage deployment (`INR 0` cloud expenditure). |
| **V2 streaming** | Deferred beyond V1 | Real-time event streaming, sub-minute identity updates, and online feature serving remain out of V1 batch scope. |

---

## 2. Warehouse Layer Architecture & Fact Constellation

Customer360 uses a multi-layer Snowflake architecture (`CUSTOMER360` database) culminating in a **fact constellation** (`CORE`) fed by a bitemporal identity bridge (`INTEGRATION`) and feeding three single-cutoff candidate consumption tables (`MARTS`):

```text
RAW (4 external-stage tables)
  └─> STAGING (4 typed UTC-normalized views)
        └─> INTEGRATION (4 incremental channel tables + identity resolution views + bitemporal bridge + profile slices)
              └─> CORE (5 conformed dimensions + 3 facts sharing conformed keys)
                    └─> MARTS (3 single-cutoff candidate tables)
AUDIT (INGESTION_BATCH_AUDIT, DOWNSTREAM_BATCH_AUDIT)
```

- **Schema Routing**: Configured via [generate_schema_name.sql](../../dbt_project/macros/generate_schema_name.sql); under `target.name == 'offline'` with `target.schema == 'STAGING'`, custom schemas resolve explicitly to `INTEGRATION`, `CORE`, and `MARTS` (while default target schemas follow `<target_schema>_<custom_schema>` in non-offline environments).
- **Cutoffs & Reproducibility**: The [identity_knowledge_cutoff.sql](../../dbt_project/macros/identity_knowledge_cutoff.sql) macro binds a canonical UTC `TIMESTAMP_NTZ(6)` cutoff (`var('identity_knowledge_cutoff_utc')`, defaulting to `run_started_at`). Production/dry-run orchestration pins one cutoff across `bridge_customer_identity`, `dim_customer`, facts, marts, and reconciliation tests.

---

## 3. Entity-Relationship Diagram

```mermaid
erDiagram
    bridge_customer_identity {
        varchar identity_version_key PK
        varchar source_system
        varchar source_customer_id
        varchar customer_id
        varchar owner_crm_id
        varchar match_status
        timestamp_ntz valid_from
        timestamp_ntz valid_to
        timestamp_ntz known_from
        timestamp_ntz known_to
    }

    dim_customer {
        varchar customer_sk PK
        varchar customer_id
        varchar anchor_source
        boolean anchor_is_synthetic
        varchar crm_customer_id
        varchar customer_name
        varchar city
        varchar loyalty_tier
        timestamp_ntz valid_from
        timestamp_ntz valid_to
        boolean is_current
        boolean is_unknown
        timestamp_ntz knowledge_cutoff
    }

    dim_product {
        varchar product_sk PK
        number product_id
        number category_id
        varchar category_code
        varchar brand
        varchar attribute_source
    }

    dim_channel {
        varchar channel_sk PK
        varchar channel_name
    }

    dim_date {
        number date_key PK
        date full_date
        number calendar_year
        number calendar_quarter
        number calendar_month
        boolean is_weekend
    }

    dim_store {
        varchar store_sk PK
        varchar store_id
        boolean is_synthetic
    }

    fact_events {
        varchar event_key PK
        varchar customer_sk FK
        varchar product_sk FK
        varchar channel_sk FK
        number date_key FK
        varchar session_key
        varchar session_status
        timestamp_ntz event_time
        varchar event_type
        number event_price
        number event_count
        boolean is_zero_price
        timestamp_ntz knowledge_cutoff
    }

    fact_transactions {
        varchar transaction_line_key PK
        varchar customer_sk FK
        varchar product_sk FK
        varchar store_sk FK
        varchar channel_sk FK
        number date_key FK
        varchar transaction_id
        varchar line_id
        timestamp_ntz transaction_time
        number quantity
        number unit_price
        number line_amount
        timestamp_ntz knowledge_cutoff
    }

    fact_sessions {
        varchar session_key PK
        varchar first_event_key FK
        varchar customer_sk FK
        varchar channel_sk FK
        number date_key FK
        timestamp_ntz session_start
        timestamp_ntz session_end
        number event_count
        number view_count
        number cart_count
        number purchase_count
        number observed_duration_seconds
        timestamp_ntz knowledge_cutoff
    }

    mart_customer_360 {
        varchar customer_id PK
        timestamp_ntz knowledge_cutoff
        boolean is_unknown
        varchar customer_status
        number web_event_count
        number mobile_event_count
        number pos_line_count
        number synthetic_pos_amount
    }

    mart_customer_segments {
        varchar customer_id PK
        timestamp_ntz knowledge_cutoff
        varchar primary_segment
        varchar segment_rule_version
        number active_channel_count
        number activity_recency_days
    }

    mart_customer_features {
        varchar feature_key PK
        varchar customer_id
        timestamp_ntz feature_cutoff
        timestamp_ntz knowledge_cutoff
        varchar availability_basis
        varchar feature_version
        number web_event_7d
        number pos_line_lifetime
    }

    bridge_customer_identity ||--o{ dim_customer : "anchors durable customer_id"
    dim_customer ||--o{ fact_events : "as-of event_time via customer_sk"
    dim_customer ||--o{ fact_transactions : "as-of transaction_time via customer_sk"
    dim_customer ||--o{ fact_sessions : "at session_start via customer_sk"
    dim_product ||--o{ fact_events : "product_sk"
    dim_product ||--o{ fact_transactions : "product_sk"
    dim_channel ||--o{ fact_events : "channel_sk"
    dim_channel ||--o{ fact_transactions : "channel_sk"
    dim_channel ||--o{ fact_sessions : "channel_sk"
    dim_date ||--o{ fact_events : "date_key"
    dim_date ||--o{ fact_transactions : "date_key"
    dim_date ||--o{ fact_sessions : "date_key"
    dim_store ||--o{ fact_transactions : "store_sk"
    fact_events ||--o{ fact_sessions : "aggregates VALID_SESSION events"
    dim_customer ||--o| mart_customer_360 : "current profile at cutoff"
    mart_customer_360 ||--o| mart_customer_segments : "excludes unknown bucket"
    dim_customer ||--o| mart_customer_features : "current known customers only"
```

---

## 4. Conformed Dimensions (`CORE` Schema)

All five dimensions are materialized as tables in `CUSTOMER360.CORE`. Every dimension defines a deterministic surrogate key (`VARCHAR(64)` lowercase hex `SHA-256`, except numeric `YYYYMMDD` `date_key`) and reserves an explicit unknown member so unresolved lookups never drop facts or silently merge distinct identities.

| Model | Grain | Primary Key | Key Derivation | Unknown Member | Expected Rows (Local Source Profile) |
|---|---|---|---|---|---:|
| `dim_customer` | One coalesced SCD Type 2 version per `(customer_id, valid_from)` at the pinned knowledge cutoff | `customer_sk` | `sha2('customer-version:v1:' \|\| customer_id \|\| ':' \|\| to_char(valid_from, 'YYYYMMDDHH24MISSFF6'), 256)` | `sha2('unknown:customer', 256)` (`is_unknown = true`, `anchor_source = 'unknown'`) | Reconstructed per cutoff |
| `dim_product` | One shared product across `web`, `pos`, and `mobile` channels | `product_sk` | `sha2('product:' \|\| product_id::varchar, 256)` | `sha2('unknown:product', 256)` (`product_id = null`) | `121,529` (`121,528` + unknown) |
| `dim_channel` | One source channel | `channel_sk` | `sha2('channel:' \|\| channel_name, 256)` (`web`, `mobile`, `pos`, `crm`, `unknown`) | `sha2('channel:unknown', 256)` | `5` |
| `dim_date` | One continuous UTC calendar day spanning observed activity bounds | `date_key` | `to_char(full_date, 'YYYYMMDD')::number(8,0)` | `0::number(8,0)` (`full_date = null`) | `32` (`2019-10-01`..`31` + `0`) |
| `dim_store` | One synthetic POS store | `store_sk` | `sha2('pos:store:' \|\| store_id, 256)` | `sha2('unknown:store', 256)` (`store_id = null`) | `21` (`20` + unknown) |

### SCD Type 2 Implementation (`dim_customer`)

1. **Profile slicing (`int_customer_profile_periods`)**: Selects open knowledge versions from `bridge_customer_identity` at `known_from <= K and (known_to is null or K < known_to)` (`K = identity_knowledge_cutoff()`), identifies canonical anchor spans, and intersects `crm` ownership mappings with synthetic `int_crm_versions` (`ingested_at <= K`, `updated_at <= K`, `is_synthetic = true`).
2. **Boundary preservation**: Slicing instants include both starts and ends of anchor spans and CRM attribute spans so temporary anchor gaps remain visible rather than falsely bridged.
3. **Adjacent coalescing (`dim_customer`)**: Window functions (`lag(valid_to)` and `lag(...)` over the eight tracked attributes `anchor_source`, `anchor_is_synthetic`, `crm_customer_id`, `customer_name`, `city`, `loyalty_tier`, `profile_source`, `is_synthetic_profile`) collapse consecutive identical effective intervals (`[valid_from, valid_to)`) while preserving gaps (`previous_end is distinct from valid_from`).
4. **Current & historical provenance**: `is_current` is `valid_to is null`; `anchor_source` / `anchor_is_synthetic` remain distinct from `profile_source` / `is_synthetic_profile` (so a real REES46 web anchor enriched by a synthetic CRM profile is explicitly flagged).
5. **PII exclusion**: Matching evidence (`email`, `loyalty_id`, raw source tokens) is excluded from `dim_customer`; only approved synthetic `customer_name`, `city`, and `loyalty_tier` propagate.
6. **Temporal guarantee**: Mandatory dbt tests (`assert_customer_dimension_intervals`, `assert_customer_dimension_coverage`, `assert_customer_profile_provenance`, `assert_customer_profile_reconciliation`) enforce non-overlapping contiguous-per-version intervals, unique open current rows where present, exact slice reconciliation, and valid CRM provenance.

---

## 5. Bitemporal Identity Bridge (`INTEGRATION.bridge_customer_identity`)

| Aspect | Implemented Behavior |
|---|---|
| **Materialization** | `incremental` (`incremental_strategy='merge'`, `unique_key='identity_version_key'`, `merge_update_columns=['known_to']`, `on_schema_change='fail'`, `full_refresh=false`) |
| **Grain** | One source identity (`source_system`, `source_customer_id`) per effective interval `[valid_from, valid_to)` and knowledge interval `[known_from, known_to)` |
| **Resolution Pipeline** | `int_identity_evidence` -> `int_identity_candidates` + `int_identity_conflicts` -> `int_identity_decisions` -> `int_identity_periods` -> `int_identity_assignments` -> `bridge_customer_identity` |
| **Match Channels** | Exact channel-scoped matching only: `web` (`user_id` -> `web_user_id`), `pos` (`loyalty_id` -> `loyalty_id`), `mobile` (`email` -> `email` under `@example.invalid`); never merges CRM-to-CRM or matches on names/cities |
| **Anchor Precedence** | Durable `customer_id = sha2('customer:v1:' || anchor, 256)` where `anchor` is `'web:' || web_id` when matched to a web-linked CRM group (`WEB_ANCHOR`), else `'crm:' || owner_crm_id` when matched to CRM only, else `'source_system:source_customer_id'` when `STANDALONE` or `CONFLICT` |
| **Bitemporal MERGE** | Compares full effective intervals per `(source_system, source_customer_id)` against open rows (`known_to is null`). Changed identities close prior rows by setting `known_to = K` and insert replacement rows with `known_from = K, known_to = null`. Safety gates block owner replacement, established-identity deletion, earliest-observation retraction, or silent release of an established `CONFLICT` |

---

## 6. Fact Tables (`CORE` Schema)

All three facts are rebuilt as `CORE` tables at the pinned `identity_knowledge_cutoff_utc` using [resolve_activity_dimensions.sql](../../dbt_project/macros/resolve_activity_dimensions.sql) for point-in-time (`as-of` `activity_time`) resolution across `bridge_customer_identity` and `dim_customer`.

| Fact Model | Grain | Primary Key | Foreign Keys | Key Measures & Rules |
|---|---|---|---|---|
| `fact_events` | One accepted `web` or `mobile` occurrence (`ingested_at <= K`, `event_time <= K`) | `event_key` (`source_occurrence_key`) | `customer_sk`, `product_sk`, `channel_sk`, `date_key` | `event_price` (`NUMBER(18,2)`), `event_count = 1`, `is_zero_price`, `session_status` (`VALID_SESSION`, `MISSING_SESSION`, `AMBIGUOUS_SESSION`), `session_key` (null unless `VALID_SESSION`). Web/mobile event prices are **never** treated as confirmed order revenue. |
| `fact_transactions` | One deduplicated synthetic `pos` transaction line (`ingested_at <= K`, `transaction_time <= K`) | `transaction_line_key` (`business_key`) | `customer_sk`, `product_sk`, `store_sk`, `channel_sk`, `date_key` | `quantity` (`NUMBER(19,0)`), `unit_price` (`NUMBER(18,2)`), `line_amount` (`NUMBER(38,2)` derived exact `quantity * unit_price`). Synthetic currency; **never** summed with `fact_events.event_price`. |
| `fact_sessions` | One unambiguous source-scoped session (`session_status = 'VALID_SESSION'` in `fact_events`) | `session_key` (`sha2('session:v1:' \|\| source_system \|\| ':' \|\| source_session_id, 256)`) | `first_event_key` (`fact_events.event_key`), `customer_sk`, `channel_sk`, `date_key` | `session_start`, `session_end`, `event_count`, `view_count`, `cart_count`, `purchase_count`, `observed_duration_seconds` (`NUMBER(38,6)`). Attributed to the customer at the earliest event `(event_time, event_key)`; excludes missing/ambiguous sessions while retaining their raw events in `fact_events`. |

- **Fact Constellation Integrity**: Facts must never be joined directly to one another in analytical queries; customer-level analytics must preaggregate each fact independently to `customer_id` before joining.

---

## 7. Analytical & Feature Candidate Marts (`MARTS` Schema)

All three models in `CUSTOMER360.MARTS` are candidate analytical tables materialized at a pinned `identity_knowledge_cutoff_utc`, not immutable historical snapshot tables or live production publications.

| Mart Model | Grain & Key | Inclusion & Boundary Rules | Analytical / Governance Safeguards |
|---|---|---|---|
| `mart_customer_360` | One row per known or activity-bearing durable `customer_id` (PK) at cutoff `K` | Unifies `CURRENT` profiles (`valid_from <= K < valid_to`), `HISTORICAL_ACTIVITY` anchors, and `UNKNOWN` (when unresolved activity exists) | Preaggregates events, sessions, and POS lines separately (no fact fan-out); omits names, emails, loyalty IDs, CRM IDs, and source customer IDs. |
| `mart_customer_segments` | One row per non-unknown durable `customer_id` (PK) at cutoff `K` | Excludes `UNKNOWN`; consumes `mart_customer_360` + `fact_transactions` | Exclusive `primary_segment` (`segment_rule_version = '1.0'`) evaluated in strict precedence: `HISTORICAL_ACTIVITY` > `NO_OBSERVED_ACTIVITY` > `OMNICHANNEL` > `POS_REPEAT` > `POS_SINGLE` > `DIGITAL_PURCHASE_EVENT` > `DIGITAL_CART` > `DIGITAL_BROWSE`. Recency uses cohort maximum `observation_reference_at`, not wall-clock today. |
| `mart_customer_features` | One row per current non-unknown `customer_id` at explicit `K`; PK `feature_key` (`sha2('features:v1:' \|\| customer_id \|\| ':' \|\| K_micros, 256)`), unique `customer_id` | Requires explicit `identity_knowledge_cutoff_utc`; strict pre-cutoff activity (`event_time < K`, `transaction_time < K`, `ingested_at <= K`) | `availability_basis = 'ACTUAL_INGESTION'`, `feature_version = '1.0'`. Computes `[K-7d, K)`, `[K-30d, K)`, and `lifetime (< K)` metrics across web, mobile, and POS, re-evaluating pre-cutoff `VALID_SESSION` ownership directly from visible `fact_events`. |

---

## 8. Data Quality Verification Summary

- **Snowflake Constraints**: Informational primary key constraints on `AUDIT` tables; dimensional integrity is enforced by `dbt` generic (`195`) and singular (`48`) data tests (`243` registered total across `27` models and `6` sources) with `severity: error` / fail-closed configuration rather than warehouse enforced FK constraints.
- **Analytical Verification**: Jinja2/SQLite integration tests validate bitemporal identity resolution, SCD2 coalescing, activity dimension lookup, session ownership boundaries, candidate mart cutoffs, and cross-mart consistency ([assert_mart_cohort_consistency.sql](../../dbt_project/tests/assert_mart_cohort_consistency.sql)).
- **Design Lineage**: Preserves [Kimball Grain](https://www.kimballgroup.com/data-warehouse-business-intelligence-resources/kimball-techniques/dimensional-modeling-techniques/grain/) and [Power BI Star Schema](https://learn.microsoft.com/en-us/power-bi/guidance/star-schema) principles reviewed during Phase 02 (`revision 1.0.28`). Full layer-by-layer column definitions appear in [customer360_data_dictionary.md](../data_dictionary/customer360_data_dictionary.md).
