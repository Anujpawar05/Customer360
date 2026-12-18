# Customer360 - Transformation Pipeline

## 1. Objective

Transform validated source records into typed staging models,
incrementally reconciled integration models and reusable
dimensional warehouse tables.

## 2. Architecture

RAW -> STAGING -> INTEGRATION -> CORE -> MARTS

AUDIT provides batch reconciliation and downstream processing
state management.

## 3. Technology

- dbt Core: 1.12.8
- dbt Snowflake adapter: 1.12.6
- Python: 3.13.9 (local regression environment)
- Snowflake: target warehouse
- Docker: isolated development environment
- Apache Airflow: orchestration platform

## 4. Source Inventory

| Source | Published Records | Data Origin |
|---|---:|---|
| Web | 10,000 | Real historical REES46 |
| CRM | 200,000 | Synthetic |
| POS | 500,000 | Synthetic |
| Mobile | 1,000,000 | Synthetic |
| Total | 1,710,000 | Mixed |

Six dbt sources are registered: four raw tables and two
audit tables.

## 5. Staging Layer

Materialization: views.

- stg_web_events
- stg_crm_customers
- stg_pos_transactions
- stg_mobile_events

Responsibilities:

- Explicit numeric and timestamp conversion.
- UTC timestamp normalization.
- Nullable attribute normalization.
- Mobile VARIANT attribute extraction.
- Source metadata and lineage preservation.
- Web zero-price and missing-session quality flags.

## 6. Incremental Integration Layer

Materialization: incremental merge.

| Model | Merge Key |
|---|---|
| int_web_events | source_occurrence_key |
| int_crm_versions | crm_customer_id, updated_at |
| int_pos_transactions | business_key |
| int_mobile_events | business_key |

Incremental selection uses committed ingestion batches and
downstream processing state rather than event-time watermarks.

Affected keys retrieve historical committed observations.
Deterministic deduplication preserves the earliest ingested
observation.

Conflicting business payloads are detected through mandatory
data tests before merge execution.

Automatic full refresh is disabled. Schema changes fail
rather than silently modifying existing integration tables.

## 7. Reusable Macros

- downstream_batch_state
- pending_batches
- deduplicate_records
- detect_payload_conflicts
- incremental_source_records
- generate_schema_name
- identity_knowledge_cutoff (added in Phase 06)
- resolve_activity_dimensions (added in Phase 06)

## 8. Downstream Audit Ledger

CUSTOMER360.AUDIT.DOWNSTREAM_BATCH_AUDIT

The ledger records successfully published downstream batches
with publication identity, source checksum, record count,
contract version and completion timestamp.

Batch states:

- PENDING
- PROCESSED
- BLOCK_DUPLICATE
- BLOCK_ORPHAN
- BLOCK_INVALID
- BLOCK_CONFLICT

Blocking audit states suppress pending batch selection.
Orchestration must enforce mandatory error tests before
executing transformations.

Empty batches require downstream acknowledgment.

## 9. Independent Dimensions

Materialization: tables.

| Dimension | Expected Members Including Unknown |
|---|---:|
| dim_channel | 5 |
| dim_date | 32 |
| dim_store | 21 |
| dim_product | 121,529 |

Surrogate keys use deterministic SHA-256 values, except
date_key, which uses numeric YYYYMMDD representation.

Each dimension includes a reserved unknown member.

Expected member counts were calculated locally from the
published source data, not from Snowflake execution.

## 10. Product Catalog

- Distinct web products: 4,148
- Distinct POS products: 119,814
- Distinct mobile products: 98,284
- Products shared across all three channels: 3,244
- Consolidated distinct products: 121,528
- Products without published web observations: 117,380
- Products with multiple observed attribute combinations: 0

Web attribute precedence:

1. Greater non-null attribute completeness.
2. Most recent event timestamp.
3. Ascending source occurrence key.

Missing catalog attributes remain NULL.

The consolidated product dimension is not a historical
point-in-time product catalog.

## 11. Data Quality Verification

| Metric | Verified Result |
|---|---:|
| Published records inspected | 1,710,000 |
| Activity records profiled | 1,510,000 |
| Signed 64-bit identifier checks | 1,670,000 |
| Timestamp precision checks | 1,910,000 |
| Identifier overflow | 0 |
| Excess timestamp precision | 0 |
| Web zero-price records | 11 |
| Web missing sessions | 0 |
| Web missing category code | 3,277 |
| Web missing brand | 1,442 |
| Distinct POS stores | 20 |

Calendar coverage: 2019-10-01 through 2019-10-31.

## 12. Testing Results

| Test Category | Result |
|---|---|
| Python regression suite | 171 passed |
| Python regression execution time | 0.99 seconds |
| Local incremental behavioural checks | 13 passed |
| dbt generic tests | 91 registered |
| dbt singular tests | 19 registered |
| Total dbt tests | 110 registered |

Local behavioural checks exercised rendered SQL macros with
synthetic fixtures using SQLite-compatible SQL adaptations.

dbt parsing verified model registration, source dependencies,
schema routing, materialization and mandatory test severity.

Registered dbt tests have not been executed in Snowflake.

## 13. Security and Cost Controls

- No cloud resources provisioned.
- No Snowflake connections established.
- Cloud expenditure: INR 0.
- Credentials and profiles excluded from Git.
- Source datasets excluded from Git.
- Generated dbt artifacts excluded from Git.
- Preserve real and synthetic data provenance.
- No fabricated product or store attributes.

## 14. Known Limitations (Phase 05 Historical Baseline & Current Scope)

- Snowflake SQL, `MERGE`, and runtime `dbt run` / `dbt build` / `dbt test` behaviour remain unverified in live Snowflake.
- Production schema routing targets (`target.name == 'offline'` override in `generate_schema_name.sql`) and live warehouse role configuration remain deferred to authorized cloud deployment.
- Atomic downstream publication (`DOWNSTREAM_BATCH_AUDIT`) and single-writer production serialization remain gated on live Snowflake/Airflow production enablement.
- Product attribute enrichment (`dim_product`) is bounded by the `10,000`-record published web sample (`4,148` distinct web products vs `121,528` cross-channel products).
- *(Historical note from 2026-12-09)*: At the initial Phase 05 checkpoint (`12` models, `110` dbt tests), customer-dependent dimensions and facts were still pending; those models (`bridge_customer_identity`, `dim_customer`, facts, and marts) were subsequently implemented and locally verified in Phases 06–08 as documented in the sections below and [customer360_dimensional_model.md](customer360_dimensional_model.md).

## 15. Implementation Status

### Historical Phase 05 Checkpoint (2026-12-09)

At Phase 05 closure, `12` independent models (`4` staging, `4` incremental integration, `4` independent dimensions), `6` macros, `6` sources, `110` registered dbt tests, and `171` Python tests were verified locally (`0.99 s`), prior to identity resolution, facts, and marts.

### Reconciled Current Implementation Scope (Through Step 10.7 / 11.3)

- **Locally verified implementation**: `6` dbt sources, `27` dbt models (`4` STAGING, `12` INTEGRATION including bitemporal `bridge_customer_identity`, `8` CORE dimensions/facts, `3` MARTS candidate tables), `8` macros, and `243` registered dbt data tests (`195` YAML + `48` singular tests) verified via offline `dbt parse` (`DBT_PARSE_VERIFIED`), Airflow `3.4.1` `LOCAL_DRY_RUN_VERIFIED` orchestration, SQLite/Jinja integration suites, and CI (`355` passed / `0` skipped on Linux CI; `354` passed / `1` symlink privilege skip on non-elevated Windows).
- **Synthetic demonstrations**: Held-out `415`-identity SQLite accuracy suite (`100%` precision, `99.3388%` recall), synthetic CRM/POS/mobile inputs (`1.70M` rows), and the SQLite/CSV Power BI report (`Customer360_Synthetic_Demo.pbix`).
- **Cloud-deferred execution & V2 streaming**: Live Snowflake compilation/execution, AWS S3 transfers, runtime warehouse `dbt test` execution, production Power BI Snowflake refresh, and V2 real-time streaming remain deferred (`INR 0`).

## Identity evidence

The restricted INTEGRATION view `int_identity_evidence` preserves one row per
`(source_system, source_occurrence_key, evidence_type)`. Web activities supply
a numeric web identifier, POS lines a case-sensitive loyalty ID, and mobile
events a lowercased synthetic email. Each CRM version supplies all three
evidence types. Missing values retain a row with a null token. Invalid tokens
are null and fail validation. The source locator points back to the original
observation. Keep evidence values out of reports, logs and published marts.

`observed_at` records activity time or CRM update time in UTC. `ingested_at`
records warehouse ingestion. Identity decisions and knowledge intervals belong
to later processing. Shared tokens, conflicting observations and multiple
versions remain visible for that processing.

The local Phase 06.1.2 profile checked 18 RAW files and 1,710,000 rows.
The 200,000 CRM rows represented 100,000 customers and 100,003 versions,
with 99,997 repeated version rows. The web snapshot contained 10,000 events.
The counts below combine evidence across observed CRM versions.

| Channel | Source identities | One CRM candidate | None | Multiple |
|---|---:|---:|---:|---:|
| Web | 2,867 | 2,867 | 0 | 0 |
| POS | 91,706 | 73,402 | 18,304 | 0 |
| Mobile | 86,473 | 69,180 | 17,293 | 0 |

All 18,304 POS identities without candidates lacked loyalty evidence.
All 17,293 mobile identities without candidates had an email. These
diagnostics measure historical candidate availability. Matching accuracy
requires separate held-out evaluation.

## Deterministic CRM candidates

The restricted INTEGRATION view `int_identity_candidates` keeps a row per visible
web event, POS line or mobile event keyed by source system and occurrence key.
It matches normalized web IDs, case-sensitive loyalty IDs and synthetic email
addresses only within their respective evidence types. It exposes source and CRM
lineage without projecting the email or loyalty token.

Both the activity and CRM evidence must be ingested by the inclusive UTC knowledge
cutoff. The activity time must also be at or before that cutoff. CRM ownership
starts at the version update time and ends just before the next visible update.
A missing or invalid replacement retires the previous value. Versions with the
same customer, evidence type and start time are excluded and fail validation.
A late correction can change a later evaluation while the earlier cutoff can
be replayed against retained version history.

The default cutoff is the dbt invocation start embedded when the view is built.
For reproducible builds and tests, pin the same `identity_knowledge_cutoff_utc`
string for both, for example `2026-01-05T00:00:00.000000Z`. This is warehouse
ingestion time. A historical simulation would require a separate availability
clock. No 2019 availability is inferred from the activity date.

A missing token, an unmatched token and multiple owners remain distinguishable.
Invalid tokens fail the status test. Only one eligible owner can supply a
provisional CRM ID. Cross-observation conflicts still require resolution before
creating durable links. Occurrence totals must stay separate from counts of
distinct identities or customers.

The offline regression tests render the model and both singular tests with
Jinja2 and run synthetic records in SQLite 3.39 or later. They use a timestamp
adapter and fixed UTC values. Warehouse execution is still required to validate
Snowflake semantics.

## Identity conflict handling

Two restricted INTEGRATION views use the cutoff from `int_identity_candidates`.
Build and check the candidate and decision chain with one pinned UTC cutoff.
All decisions are provisional. This step does not publish a bridge, change
customer IDs or use the evaluation truth files.

`int_identity_conflicts` records the earliest conflict for each source system
and source customer ID at that cutoff. It compares distinct claimants within
one channel and evidence type. When a second identity uses a valid token, both
claimants enter conflict at the second claim, even if the first has no later
events. Each additional claimant enters conflict at its own first use. Repeated
uses by the same identity do not count as competing claims. A second distinct
CRM owner for one source identity also triggers conflict. A token change that
still identifies the same owner does not, by itself, cause a conflict.

All activity at the conflict time is affected. Ties use the following priority
for the reported reason, from highest to lowest.

1. Invalid or inconsistent evidence
2. Multiple eligible CRM owners on one occurrence
3. Contradictory CRM owners across occurrences
4. A token shared by multiple source identities

`int_identity_decisions` preserves one row per visible channel occurrence.
Before a conflict, an exact unique candidate yields MATCHED. Missing or
unowned evidence yields STANDALONE. At and after a conflict, the identity
stays in CONFLICT for that evaluation. Only MATCHED rows expose the CRM ID
and version reference. No decision projects the token value. Invalid evidence
still fails upstream quality checks.

The effective time comes from observed activity. A later knowledge cutoff can
reveal a late claim with an earlier effective time. The bridge must consume
the conflict boundaries even for inactive claimants and preserve earlier
knowledge versions. These views alone do not persist decision history.

The local fixtures use integer instants to test ordering, cutoff replay and
conflict scenarios in SQLite. The independent dbt checks reconcile candidate
coverage, conflict timing and CRM references. Snowflake execution and
held-out matching accuracy require separate verification.

## Versioned customer identity bridge

The restricted INTEGRATION layer builds effective intervals in
`int_identity_periods`, applies the approved anchor policy in
`int_identity_assignments` and persists changes in `bridge_customer_identity`.
Each observed identity, including CRM-only and unmatched identities, starts
with its first visible observation. A unique match links to an eligible CRM
owner. The group uses the observed web anchor when present and the CRM anchor
otherwise. A standalone or conflicted identity keeps its own namespace hash.
Customer IDs use SHA-256 over the fixed source namespace and canonical source
identifier. These hashes are identifiers, not anonymization.

Intervals use [valid_from, valid_to) for effective time and [known_from,
known_to) for knowledge time, with NULL ends meaning open-ended. The stable
version key hashes source, effective start, knowledge start and source ID.
Effective boundaries include actual activity, earliest conflict boundaries,
CRM token retirement and competing CRM claims, and changes to the web anchor.
Multiple contradictory states at one instant suspend matching. When an
observed web anchor is added or removed, split the associated CRM group's
intervals at that boundary. Unchanged CRM attributes or repeat observations
need not change an assignment. No automatic CRM-to-CRM merge.

The incremental dbt MERGE compares complete effective intervals against open
knowledge generations. It closes a changed identity's former generation and
inserts its replacement at a strictly later cutoff in the same MERGE. Only
known_to can be updated. Unchanged rows stay untouched. An identical replay
does nothing. A prior dispute cannot automatically be released. A correction
that substitutes a new CRM owner, removes an established identity or moves its
first observation forward blocks the delta, and current-map reconciliation
must fail. Those exceptional cases need explicit review while the old
published knowledge remains accessible.

The orchestrator must serialize writes and pin one UTC
identity_knowledge_cutoff_utc for candidates, periods, bridge and validation.
Validate the upstream evidence and conflict chain before writing the bridge.
Do not publish downstream tables if a test fails, and do not full-refresh
the bridge. Backward cutoffs are for read-only historical lookups. Use both
half-open intervals in every as-of lookup. A historical lookup does not
implicitly create a prior publication. Retain the underlying source history.

The mandatory quality checks validate effective and knowledge intervals,
complete mapping coverage, CRM group anchors and exact reconciliation to the
proposed assignments. Offline fixtures execute the rendered SQL in SQLite
and emulate the keyed MERGE, updating only known_to. They do not validate
the actual Snowflake write, concurrency, held-out accuracy, or downstream
publication. These remain future verification tasks.

## Golden customer profile and SCD Type 2

The restricted INTEGRATION view `int_customer_profile_periods` reads bridge
versions known at the operational UTC cutoff and the complete accepted
`int_crm_versions` history visible by that cutoff. It intersects CRM
ownership with effective CRM attribute periods and constructs slices at
anchor starts, ends, and attribute boundaries. No names, email, city or
behavior are used as matching evidence. Only the approved synthetic CRM
name, city and loyalty tier enrich the profile; email and loyalty tokens are
excluded. Canonical CRM IDs follow the evidence namespace. Anchor source
provenance and synthetic profile provenance are distinct, especially for
a real web anchor enriched by synthetic CRM records.

`CORE.DIM_CUSTOMER` is a rebuilt table at one pinned knowledge cutoff. It
coalesces adjacent slices with identical business attributes and provenance,
but preserves gaps if an anchor is temporarily inactive. Each version uses
a stable SHA-256 customer_sk over the durable customer_id and effective start.
Attributes and validity use half-open UTC ranges [valid_from, valid_to).
An open-ended version is current. Repeated unchanged CRM versions do not
generate new SCD2 rows. Late attribute changes reconstruct the affected
effective history. Rebuilds at an older cutoff are for isolated historical
validation only, never overwriting a published result.

The reserved unknown row has a stable hash of unknown:customer for its
customer_id and customer_sk, null attributes and null validity endpoints.
Use it only for unresolved dimension lookup, never as a merge identity.
Identifiable standalone and conflicted customers receive distinct keys.

Build with a single pinned identity_knowledge_cutoff_utc shared across the
identity models. Validate bridge reconciliation before the dimension build.
Every mapped customer must resolve to exactly one effective customer version
at its activity timestamp. Checks verify intervals, key derivation, unknown
member, bridge coverage in both directions, CRM provenance at every relevant
boundary, and slice reconciliation. No future data should appear at the
chosen cutoff. Synthetic profiles must not be represented as real identity
discovery.

The retained CRM and bridge histories support deterministic historical
reconstruction. The dimension table itself holds a single knowledge
evaluation, not all historical knowledge publications. Immutable published
feature snapshots and serialized publication remain future orchestration work.
The approved CRM source snapshot capture belongs to controlled extraction
and orchestration; this dimension deliberately uses all accepted CRM versions
because a periodic snapshot can miss intermediate changes. Actual Snowflake
execution, role/access verification, and performance are pending.

## Identity-aware facts and observed sessions

The CORE fact tables are rebuildable candidates at one pinned UTC identity
knowledge cutoff. The common activity dimension lookup uses the source
occurrence, effective identity period and knowledge period, then selects the
customer SCD2 version effective at activity time at that same cutoff.
Unresolved lookups use reserved unknown members; mandatory tests reject
missing mappings for identifiable activity, unexpected dimension keys,
duplicate grain keys and reconciliation failures.

- fact_events: one accepted web or mobile occurrence, preserving identical
  payloads. Event price is not revenue. Retain source lineage, customer and
  product keys, event counts, quality flags and source-scoped session status.
- fact_transactions: one deduplicated synthetic POS transaction line by
  business key, exact decimal quantity-times-unit-price line amount, store
  and activity-time customer attribution. Do not infer currency or combine
  event prices with POS amounts.
- fact_sessions: one unambiguous source-scoped session. Missing session IDs
  and distinct source owners sharing a session ID are excluded only from
  session aggregates; their events remain in fact_events with explicit status.
  Ownership is checked by source customer ID, not by merged CRM identity.
  Start date and customer come from the first observed event, with event key
  as a stable tie-breaker. Duration is observed elapsed time, not engagement
  time; sessions may be partial at cohort boundaries. Late events recompute
  impacted sessions and may change session eligibility.

The initial table rebuild strategy favors correctness over premature
incremental optimization. Pin the same identity cutoff for the bridge,
customer dimension, facts and reconciliation tests in a controlled build.
Use fact grains independently; do not join raw facts to one another for
analytics or sum their incompatible measures. Publication, warehouse SQL
execution, exact Snowflake numeric behavior and performance remain unverified
offline. No cloud resources are provisioned by this step.

## Synthetic identity accuracy evaluation

Evaluate the existing identity bridge independently from matching. For one
effective activity time and one knowledge cutoff, the evaluation population
contains each source-scoped identity once. Truth labels are assigned by a
separate controlled synthetic fixture before scoring and are never provided
to the evidence, candidates, conflicts, decisions, periods, assignments or
bridge SQL. The evaluator scores all unordered cross-source pairs implied
by the returned customer IDs, including indirect cross-channel links.
Same-source pairs and duplicate observations do not inflate the score.
Group/source counts and joint truth/prediction counts avoid enumerating
all identity pairs. Explicit abstentions and separate provisional identity
clusters can produce false negatives. Undefined precision or recall fails
the overall acceptance gate; report counts, coverage and unresolved identities.

The generated holdout contains 100 clean four-channel entities (including
20 with formatting variations), plus separate missing, ambiguous, shared,
contradictory, unmatched and late-evidence scenarios. IDs and token strings
are disjoint from the earlier hand-written test fixtures. No matching
rules are tuned by this evaluation. Use the existing SQLite/Jinja bridge
harness with the actual rendered evidence and identity SQL and emulated
keyed MERGE. Compare the same effective activity time at two knowledge
cutoffs, assert historical mapping stability and no replay version churn.
Report each scenario separately; intentionally abstained links count as
misses when truth indicates a real synthetic relationship. Precision and
recall thresholds are 98% and 90% respectively; coverage means the share
of source identities with a predicted cross-source partner.

This is a deterministic synthetic regression evaluation, not a statistically
representative estimate for the published 1.71 million records or real
customers. Do not claim warehouse accuracy from SQLite or from the staged
ground-truth CSV files without scoring actual warehouse mappings. Snowflake
execution, full-data accuracy, and performance remain pending authorized
deployment. Existing ground-truth CSVs remain restricted to evaluation and
never feed production matching. No cloud access is required for this step.

## Phase 06 verification and limitations

Phase 06 implementation changes were verified offline against the `ff5d2b4`
committed baseline across four distinct categories:

| Verification Category | Scope and Status | Verified Result |
|---|---|---|
| Executed Python test suite | Executed locally on Windows host | 247 passed (171 baseline + 76 Phase 06 integration cases) |
| Offline dbt registration | Parsed offline (`dbt parse --target offline`) | 6 sources, 24 models, 210 registered data tests |
| Local RAW and session profile | Streamed verified local RAW gzip CSVs | 1,710,000 RAW rows; 203,187 valid sessions, 1 ambiguous (2 rows) |
| Synthetic identity evaluation | Executed in SQLite on held-out fixture (`knowledge_12`) | 415 identities; 601 TP, 0 FP, 4 FN; 100% precision, 99.3388% recall, 96.8675% coverage |

- **Executed Python tests vs. registered dbt tests**: All 76 new Phase 06
  integration tests render the actual dbt SQL with Jinja2 and execute it in
  in-memory SQLite using function adapters and an emulated keyed `MERGE`.
  The 210 dbt generic and singular tests (including 28 error-level fact tests)
  are verified as registered in `target/manifest.json` only and have not been
  executed against Snowflake.
- **Expected warehouse outputs vs. local RAW profiling**: Expected counts of
  1,710,000 RAW records (10,000 web, 200,000 CRM, 500,000 POS, 1,000,000
  mobile) and 203,187 valid sessions (3,187 web and 200,000 mobile, plus 1
  ambiguous 2-row web session) come from local RAW manifest and CSV verification
  rather than live Snowflake warehouse queries.
- **Synthetic accuracy scope**: The synthetic evaluation (600 TP / 0 FP / 5 FN
  at `knowledge_10`; 601 TP / 0 FP / 4 FN at `knowledge_12`) reflects a
  controlled 415-identity generated holdout and passes the 98% precision and
  90% recall gates in SQLite, not full-scale production accuracy.

Remaining unverified items requiring authorized Snowflake and Airflow
execution:

- Live Snowflake SQL compilation, runtime execution, `MERGE` behavior, and
  fixed-point numeric semantics.
- Full-dataset (`1,710,000` record) matching accuracy against actual warehouse
  outputs.
- End-to-end publication atomicity, serialized write orchestration, and cloud
  query performance.

## Airflow local dry-run orchestration

The principal manual `customer360_batch_pipeline` DAG validates already
committed local batches and dbt project registration. Its four tasks are
`preflight`, `validate_staged_batches`, `parse_transformations`, and
`confirm_dry_run`. Only explicit `LOCAL_DRY_RUN` mode with a canonical
UTC `identity_knowledge_cutoff_utc` (six fractional digits, `Z` suffix) is
accepted. This cutoff is carried through the run and passed into dbt.
A failure prevents all downstream tasks from executing.

The scheduler uses the locked Airflow image (`customer360-airflow:3.4.0-dbt-locked`).
Source code (`/opt/customer360/src`), infrastructure SQL templates
(`/opt/customer360/infrastructure`), and `local_staging`
(`/opt/customer360/rees46/local_staging`) are mounted read-only alongside
the dbt project at `/opt/customer360/dbt`. The full source files and truth
datasets are not mounted. The DAG does not extract or publish source batches,
prompt for a CRM password, call `load_batch`, advance either checkpoint,
perform warehouse DML, or publish marts. The warehouse planner validates
manifests and physical objects; XCom carries small aggregate metadata, a
deterministic sorted-plan hash, and the cutoff—never COPY SQL, raw records,
or credential values.

`dbt parse` uses `/home/airflow/dbt-venv/bin/dbt` against `/opt/customer360/dbt`
with a temporary offline placeholder profile, separate temporary target and log
paths, an isolated subprocess environment, and disabled anonymous usage
statistics. No real profile is read and no `dbt run`, `build`, or `test`
command is executed. The fresh manifest is checked for mandatory sources,
models, and error-level data test definitions. The registered test count is
not a runtime data-test result.

The DAG is manual with catchup disabled, one active run and one active task at
a time (`retries=0` for initial deterministic validation tasks). Pilot task
timeouts are conservative limits, not measured SLAs.

### Verified Local Orchestration Results

| Check | Scope | Verified Result |
|---|---|---|
| Python test suite | Host regression + orchestration unit tests | 257 passed |
| Docker and Airflow runtime | Container mounts and scheduler execution | Verified at `/opt/customer360/dbt` |
| Airflow dry-run DAG | `preflight`, `validate_staged_batches`, `parse_transformations`, `confirm_dry_run` | All 4 tasks executed |
| Batch & storage validation | Committed local manifests and staged objects | 18 batches, 1,710,000 accepted, 0 rejected; 59 files verified |
| Offline dbt registration | Fresh parse inside Airflow dbt venv | 6 sources, 24 models, 210 registered data tests |
| Side-effect isolation | Dry-run safety invariants | 0 warehouse statements, 0 runtime dbt tests, checkpoint & publication disabled |
| Failure & recovery drill | Invalid configuration test followed by valid rerun | Rejected & blocked downstream tasks (1.86 s); user confirmed 4-task recovery |

### Local Verification vs. Production Execution

`LOCAL_DRY_RUN_VERIFIED` confirms local orchestration wiring, container mounts,
manifest/storage reconciliation, and offline dbt registration only—it is not a
production pipeline run. The following production capabilities remain pending:

- Scheduled production runs and historical backfill orchestration.
- Transient external task retries and non-interactive CRM credential handling.
- Live Snowflake execution (warehouse SQL, `COPY INTO`, dbt `run`/`build`/`test`).
- Atomic downstream publication and live checkpoint advancement.

## Customer 360 analytical candidate mart

The MARTS.mart_customer_360 table is a single pinned knowledge-cutoff
candidate for descriptive analytics. It contains current effective customer
profiles and durable historical activity anchors with facts at that cutoff;
historical anchors without a current profile retain their measures with
null profile attributes. The reserved unknown bucket is included only when
activity exists and is explicitly excluded from customer counts and future
segmentation. Event, session and synthetic POS measures are preaggregated
independently by customer_id before joining, preserving source separation
and preventing fact fan-out. Session counts inherit the first-event
attribution of the validated session fact. Purchase counts are observed
web/mobile events, not confirmed orders or financial revenue. POS lines,
distinct transaction IDs within customer, units and synthetic amount are
kept separate; per-customer distinct transaction counts must not be summed
as a global distinct transaction count. Source names, synthetic anchor/profile
flags and measure names preserve provenance. No name, email, loyalty ID,
CRM customer ID or source-customer ID is exposed in this candidate mart.
Customer IDs remain pseudonymous and access-controlled.

All inputs must share the same pinned knowledge_cutoff and valid
event/availability bounds; the candidate filters future facts and mandatory
tests reject mismatched input cutoffs, missing/unexpected keys, profile
mismatches and per-customer measure discrepancies. The current-cutoff
candidate is not a historical feature snapshot, a published consumption
view or a guarantee of live Snowflake correctness. Actual historical
availability is warehouse ingestion time, not 2019 event time.
Historical ML features require separately verified point-in-time
availability/identity/session semantics; no simulated historical availability
is inferred. Actual runtime dbt and committed publication are pending.

## Customer segmentation candidate mart

MARTS.mart_customer_segments is a descriptive candidate table, one row per
non-unknown durable customer anchor at the pinned mart knowledge cutoff.
Historical activity anchors remain separately labelled, not classified as
current customers. The unresolved unknown bucket is excluded. Primary
segment rule version 1.0 uses precedence HISTORICAL_ACTIVITY,
NO_OBSERVED_ACTIVITY, OMNICHANNEL (two or more of web, mobile and POS with
observed activity), POS_REPEAT (at least two distinct synthetic POS
transaction IDs within customer), POS_SINGLE, DIGITAL_PURCHASE_EVENT,
DIGITAL_CART and DIGITAL_BROWSE. This is an explainable exclusive rule
set, not a trained prediction model. Digital purchase events are not
confirmed orders. POS amount is synthetic; POS transaction frequency
is distinct within customer and not globally additive.

The observation reference is the maximum observed activity timestamp of
the non-unknown, same-cutoff cohort. Activity and POS recency are UTC
calendar-day differences from this reference, not today's date or a
churn label. Last POS time is aggregated from the transaction fact;
no POS activity means null POS recency, and no observed activity means
null activity recency. An all-inactive cohort has a null reference.
The actual knowledge cutoff remains distinct from the retrospective
observation reference. POS RFM-style metrics are descriptive, not
historical leakage-safe prediction features. No per-customer segment
distribution is asserted without actual warehouse execution.

Mandatory quality gates verify input cutoff alignment and temporal bounds,
non-unknown key coverage, measure and segment reconciliation, rule version
and nonnegative recency. This table is a candidate, not a published
consumption snapshot. Actual Snowflake runtime and publication are pending.

## Point-in-time customer feature candidate mart

MARTS.mart_customer_features provides one row for each non-unknown
durable customer with an effective dimension version at the explicit
UTC identity_knowledge_cutoff_utc. The same cutoff K is the feature
prediction boundary and identity knowledge boundary; execution requires
the explicit variable. The stable feature_key incorporates customer_id
and K with microsecond precision. Feature version 1.0 has availability
basis ACTUAL_INGESTION. This replaces the candidate table per build;
it is not an immutable published feature snapshot.

Events and POS lines must have their business timestamp strictly before
K and warehouse ingested_at at or before K. Windows are [K-7 days,K),
[K-30 days,K), and all visible history before K. Features separately
aggregate web/mobile views, carts, purchase events and total event
counts, plus eligible source-scoped sessions, synthetic POS line counts,
distinct transaction IDs within each customer/window, units and exact
decimal line amounts. No digital revenue inference or cross-fact fanout.
All measures are zero for customers without matching activity; last
activity and POS times and UTC calendar-day recencies remain null when
not observed. POS amounts are synthetic; transaction counts are not
necessarily additive across customers.

Sessions are reconstructed from strictly visible events, not the full
fact_sessions snapshot, because an event at K can change session owner
classification. Missing and ambiguous source sessions are excluded
from session measures only; their events remain counted. Valid sessions
are attributed to the resolved customer of the earliest observed event
(with event_key tie-break), and included in windows by their latest
observed event time. No complete-session assumption is made.

Actual warehouse ingestion is not the 2019 business event timestamp.
Historical activity is not assumed available in 2019 merely because it
occurred then. At a 2026 cutoff, old visible activity may contribute to
lifetime measures but not the recent windows. Earlier cutoffs require
a separately reconstructed upstream as-of identity/dimension/fact
snapshot with retained availability evidence; relabeling current tables
does not prove historical correctness. No simulated availability,
labels, model training, scores, or recommendation serving are implied.

Error-level quality gates verify cutoff alignment, input validity,
exact customer coverage, feature keys, timestamp/recency consistency,
and independent per-customer/window activity reconciliation. Local
fixtures validate temporal boundaries, availability, session ownership,
zero activity, no fanout, deterministic rebuild and corruption detection.
Live Snowflake execution and actual publication remain pending.

## Cross-mart quality and orchestration integration

The cross-mart singular error-level test checks coverage and shared
metrics between the current/historical/unknown Customer360 analytical
cohort and the non-unknown segmentation cohort, and between current
non-unknown customers and the feature cohort. It verifies matching
cutoffs, compatible lifetime upper bounds, and nonnegative nested
7-day, 30-day and lifetime feature windows. Analytical marts include
business activity at K; prospective features exclude it. Thus feature
lifetime counts and amounts are bounded by, not required to equal,
analytical values. Cross-mart session count equality is deliberately
not required because session ownership is independently classified
on the strictly visible pre-K event cohort. Existing individual mart
tests remain the primary reconciliation against core facts.

The local Airflow dry-run manifest gate now requires all 27 baseline
models, all six baseline sources, all ten mart singular test names
(including the new cross-mart test) and at least 243 error-level data
tests. It validates MARTS schema, table materialization and exact
model dependencies for each candidate mart. The existing manual
four-task DAG remains unchanged and still only validates committed
local batch plans and a fresh offline dbt parse. No warehouse data
tests, real publication, checkpoint advancement, or production
scheduling take place. A successful dry-run is registration and
local integrity evidence, not proof of actual Snowflake materialization
or BI/feature-store readiness. Actual data tests and atomic publication
remain gated on authorized warehouse access.

## Phase 08 local runtime verification

Phase 08 candidate marts (`MARTS.mart_customer_360`,
`MARTS.mart_customer_segments`, and `MARTS.mart_customer_features`),
cross-mart consistency checks, and updated local orchestration gates
were verified locally on the host and in the offline Airflow container:

| Verification Category | Scope | Observed Result |
|---|---|---|
| Python test suite | Full host unit + SQLite/Jinja integration suite | 290 passed in 9.92 seconds |
| Offline dbt manifest | Locked `dbt parse` (`--target offline`) | 6 sources, 27 models, 243 registered data tests |
| Airflow dry-run DAG | `customer360_batch_pipeline` (`LOCAL_DRY_RUN_VERIFIED`) | 18 batches, 1,710,000 accepted staged records, 0 rejected |
| Dry-run plan & cutoff | Pinned run configuration and deterministic plan | Cutoff `2026-12-17T15:24:57.387293Z`; Plan SHA-256 `b60bfe0618fecea2b48c627330277ec7b8f0be81d6e064c058c592fab62e6aa1` |
| Side-effect isolation | Warehouse DML, dbt runtime tests, state | 0 executed warehouse statements, 0 executed data tests, no checkpoint advancement or publication |

### Local Verification vs. Snowflake and BI Delivery

These local results verify SQL rendering, SQLite fixture semantics,
deterministic staged batch planning, and offline dbt registration only.
They do **not** constitute live Snowflake materialization (`dbt run` /
`dbt build` / `dbt test`), production warehouse performance validation,
atomic downstream publication, or Power BI dashboard delivery. Live
Snowflake execution, warehouse data-test execution, and Power BI /
feature-store consumption remain pending authorized cloud deployment.

## Step 10.6.4 runtime hardening and Airflow 3.4.1 verification

Subsequent dependency and container hardening updated the orchestration runtime
from `customer360-airflow:3.4.0-dbt-locked` to
`customer360-airflow:3.4.1-dbt-locked` (pinned `apache/airflow:3.4.1-python3.12`
`linux/amd64` digest, `urllib3==2.8.1`, and `requirements-dbt.lock` with
`/home/airflow/dbt-venv`) and changed `/opt/customer360/dbt` to read-only (`:ro`)
in `docker-compose.yml`.

Following controlled metadata migration (`FAB` revision `02ca36b0235b` ->
`20f2f9e27083`) and service recreation, manual run
`manual__2026-12-18T17:39:51.286631+00:00` of `customer360_batch_pipeline`
completed all four tasks (`LOCAL_DRY_RUN_VERIFIED`, `18` batches, `1,710,000`
accepted records, `0` rejected, `plan_sha256`
`b60bfe0618fecea2b48c627330277ec7b8f0be81d6e064c058c592fab62e6aa1`, `6`
sources, `27` models, `243` registered data tests, `0` executed warehouse
statements or data tests). Full hardening controls, regression results (`352`
passed, `1` skipped, `0` failed on native host), and remaining limitations are
recorded in
[step_10_6_4_dependency_and_runtime_hardening.md](../security/step_10_6_4_dependency_and_runtime_hardening.md).
