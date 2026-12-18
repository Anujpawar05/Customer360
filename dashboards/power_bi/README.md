# Customer360 Power BI — local synthetic demonstration

Scope: `SYNTHETIC_SQLITE_DEMO_NOT_WAREHOUSE`. Every input is generated.
This is not a sample of the 1.71 million accepted staging records and
does not measure a real business, identity accuracy or revenue. The
generator executes the repository's three rendered mart queries and
ten singular quality assertions against synthetic SQLite tables, not
Snowflake. Synthetic input amounts use unlabelled units; no currency
or revenue inference. All temporal fields are fixture timestamps;
`ACTUAL_INGESTION` in the feature mart denotes the SQL rule under test,
not observed warehouse ingestion.

The report is a local preview, not a production connector substitute.
The planned governed Snowflake consumption interface, secure Power BI
connection, live warehouse reconciliation and publication remain open.

## 1. Report artifact

- **Artifact**: `dashboards/power_bi/Customer360_Synthetic_Demo.pbix`
- **Data source**: Embedded synthetic SQLite demonstration data only (`demo_customer.csv`); no live Snowflake connection, no cloud credentials, and no Power BI service publication.
- **PBIX size**: `264,058` bytes
- **PBIX SHA-256**: `73ABBC0C62F2B82AFD2038FBAB537BCF89C5D75A30AF08D991A506FAAB8B766C`

## 2. Dataset generation and verification

From the repository root in PowerShell:

```powershell
& 'D:\Anaconda\python.exe' -B -m pytest -p no:cacheprovider tests/integration/test_power_bi_demo.py -q
& 'D:\Anaconda\python.exe' -B dashboards/power_bi/generate_demo.py --output D:\Projects\Customer360_BI_Demo
```

Use a **new** directory outside the repository; existing directories are
rejected rather than overwritten. The three mart CSVs (`mart_customer_360.csv`,
`mart_customer_segments.csv`, `mart_customer_features.csv`) are evidence of
the local build. Only `demo_customer.csv` is imported into the report: a flat,
one-row-per-known-customer projection of the validated marts at the same
cutoff (`2026-12-17T00:00:00Z`) with no fact fanout. Historical customer
feature fields remain blank, and the unknown bucket is excluded.
`demo_manifest.json` records counts, quality checks, checksums and control
totals. Do not commit generated CSV files into Git.

## 3. Report usage and Power BI Desktop import

Open `dashboards/power_bi/Customer360_Synthetic_Demo.pbix` directly in
Power BI Desktop to explore the prebuilt three-page dashboard, or rebuild
from a regenerated `demo_customer.csv`:

1. Home > Get data > Text/CSV. Select `demo_customer.csv`. Select
   Transform Data; rename the query `demo_customer`.
2. Check comma delimiter, UTF-8 and first row headers. Explicitly set
   `customer_id`, `demo_scope`, `status`, `city`, `tier`, `segment`,
   `source` fields and all feature identifiers/versions to Text. Numeric
   count, units, `active_channel_count` and recency columns are Whole
   Number; `synthetic_pos_amount` and `feature_synthetic_pos_amount_*` are
   Fixed Decimal Number. UTC timestamp strings are Date/Time (all in UTC).
   Do not convert missing historical feature values to zero. Exclude
   auto-created date hierarchy from the visuals. Never treat customer
   keys as numeric or aggregate them.
3. Close & Apply. In Report view select `demo_customer` and create each
   measure in `measures.dax` individually using New measure. Format
   `Active Customer Rate` and `Feature Coverage` as percentages, POS amounts
   as decimal numbers (not a currency symbol) and counts as whole numbers.
4. All visuals use this single table. No relationships are needed for
   this one-snapshot demo. No external data connectors or publish action.

## 4. Three report pages and interactive slicers

All pages display the synthetic demo banner (`"SYNTHETIC DEMO | SQLite-rendered
mart SQL | Not live Snowflake data"` with fixture UTC cutoff
`2026-12-17 00:00:00`) and support interactive cross-filtering and slicer
selection across customers, profiles and segments.

### Executive Overview

- Cards: `Known Customers`, `Current Customers`, `Active Customers`,
  `Active Customer Rate`, `Synthetic POS Amount`.
- Charts: clustered column chart and clustered bar chart by customer
  attributes and `primary_segment` (preserving the blank city category
  for historical profiles).
- Interactive slicers: three slicers for profile/status filtering (`city`,
  `loyalty_tier`, `customer_status`).

### Customer 360

- Cards: `Digital Events`, `Digital Purchase Events`,
  `Customer Attributed POS Transactions` (digital purchase events are
  behavioral events, not financially verified orders).
- Detail table: per-customer analytical profile, segment, channel event
  counts, POS transactions, synthetic POS amount and `last_activity_at`.
- Interactive customer filtering: searchable `customer_id` slicer to
  inspect individual synthetic customer records and reconcile filtered
  card totals.

### AI Feature Analytics

- Page scope: `CURRENT` feature-eligible customers (`560` of `600` known
  customers; `93.33%` feature coverage).
- Cards: `Feature Eligible Customers`, `Digital Events 7d`,
  `Digital Events 30d`, `Digital Events Lifetime`, `Synthetic POS Amount 7d`.
- Clustered column chart comparing overlapping `7d`, `30d` and lifetime
  digital activity windows (`7d <= 30d <= lifetime`, never stacked/summed).
- Detail table and interactive slicer for segment/attribute filtering
  (`primary_segment`). Recent activity windows are descriptive point-in-time
  features, not churn labels or trained model predictions.

## 5. Verified totals and milestone checks

Clear all slicers and filters to reconcile against `demo_manifest.json`:

| Metric / Check | Verified Result |
|---|---:|
| Known Customers | 600 |
| Current Customers | 560 |
| Historical Activity Customers | 40 |
| Active Customers | 520 (86.67% active rate) |
| Feature-Eligible Customers | 560 |
| Feature Coverage | 93.33% |
| Web Events | 846 |
| Mobile Events | 704 |
| Seven-Day Digital Events (`413` web + `352` mobile) | 765 |
| Synthetic POS Amount | 631,394.50 |
| Customer Attributed POS Transactions | 502 |
| Local SQL Quality Checks Passed | 10 / 10 |
| Host Python Test Suite | 294 / 294 passed in 10.77 seconds |

Segment counts in the synthetic fixture: seven current groups of `80` and
one `HISTORICAL_ACTIVITY` group of `40`. Clear slicers after interactive
filtering drills and confirm all totals return to the baseline above.

Official references:
- https://learn.microsoft.com/en-us/power-bi/fundamentals/desktop-getting-started
- https://learn.microsoft.com/en-us/power-bi/transform-model/desktop-measures
- https://learn.microsoft.com/en-us/power-query/connectors/snowflake
