# Data findings and reconciliation plan

## Scope and method

The development copy was used to inspect file layout and schemas. The full history was then inventoried from Parquet footers and targeted key comparisons; raw exports were not changed. The counts below describe the generated full history for the configured cohort. A full-history Iceberg build completed on 2026-12-15. Its run summary reconciled all clickstream rows into accepted events and replay rows, and all order export rows into latest lines and superseded versions. The Finance audit table was also checked against the correction source counts; measured results are recorded below.

## Raw inventory

**Dataset version:** history generator v2026.09; business dates 2024-10-01 through 2026-09-30. The source-file inventory was captured on 2026-12-16; the full curated build summarized below ran on 2026-12-15.

| Export | Files | Raw rows | Notes |
|---|---:|---:|---|
| Clickstream legacy | 30 | 35,338,244 | Month folders based on arrival date |
| Clickstream platform | 9,199 | 72,585,144 | `ingest_date` folders; includes a replay |
| **Clickstream total** | **9,229** | **107,923,388** | Two different source schemas |
| Orders | 25 | 5,310,290 | Includes a later re-export of November 2025 |
| Finance corrections | CSV | 1,891 | 1,889 distinct rows; two repeated rows |

Reference files are `products.parquet` and `promotions.csv`. The promotion CSV contains two-hour flash-sale windows and 24-hour Black Friday windows. The small development copy has the same export families and migration patterns, but it is not sufficient to rule out rare cases.

## Findings ranked by risk to promotion decisions

### 1. Clickstream replay duplicates (high)

**Detection:** The platform partition for 2026-02-16 contains 569,707 events. Comparing `event_id` against earlier arrival partitions (2026-02-09 through 2026-02-15) finds 429,495 IDs already present. The generator also reports 107,493,893 source events in its final progress output; raw clickstream rows exceed that by the same 429,495.

**Effect if missed:** Views, cart adds and purchase events in the replayed material are counted twice, overstating funnel volume and possibly promotion lift.

**Handling/accounting:** Keep one event per `event_id`; record replay rows with reason `duplicate_event_id`. Expected accepted event rows: 107,493,893, subject to the pipeline's exact count check. Preserve the raw rows as evidence.

### 2. Order export reissue with changed statuses (high)

**Detection:** `export_date=2025-12-02` and `export_date=2026-01-05` each contain 220,811 rows. All 220,811 `(order_id, line_no)` keys match; 31,012 have different statuses. The latter is the re-export of November 2025, not another set of sales.

**Effect if missed:** Counting both copies inflates line revenue and order activity. Taking the earlier copy can leave stale order status and misstate completed purchases.

**Handling/accounting:** Treat `(order_id, line_no)` as the line key and select the latest `exported_at` snapshot for the canonical line, while retaining raw/revision history. Expected canonical order-line rows: 5,310,290 âˆ’ 220,811 = 5,089,479. Every superseded export row must be accounted for as a revision, not silently discarded.

### 3. Finance discount corrections, duplicate entries and orphans (high)

**Detection:** The corrections file has 1,891 rows, 1,889 distinct full rows, and two exact repeated rows. There are 1,886 entries for missing app promotion discounts and five customer-complaint refund entries. Matching `(order_id, line_no)` against all raw order exports finds 1,884 unique correction keys; the five refund keys have no matching order line.

**Effect if missed:** Missing discounts overstate net revenue and understate discount cost. Applying repeated corrections twice would understate revenue. Silently dropping the five unmatched requests would break auditability.

**Handling/accounting:** Apply each of the 1,884 matched correction keys once, replacing the source discount with Finance's corrected discount. Retain the original and corrected discounts, before-and-after net revenue, reason and raised date on each curated order line. Preserve every source correction row in `lake.kloudkart.finance_corrections`, with dispositions for applied rows, exact duplicate copies, and unmatched requests; do not invent order lines.

**Pipeline verification (2026-12-15):** The audit table query returned 1,891 rows: 1,884 applied, two exact duplicate copies, and five unmatched requests. The corrected-lines-only query returned 1,884 lines. Original discounts total GHS 0.00 and corrected discounts total GHS 347,582.51. Net revenue on those lines was GHS 1,390,310.15 before correction and GHS 1,042,727.64 after correction, a decrease of GHS 347,582.51. The full-build summary reports the same correction count.

### 4. App order timestamps shifted by one hour (high)

**Detection:** The order-export logic adds one hour to `order_ts` for app-channel lines dated from 2025-03-01 through 2026-04-30. This is confirmed in the generator and should be independently checked against linked purchase events in the pipeline.

**Effect if missed:** Orders near a promotion boundary can move into or out of the two-hour window, changing order and revenue attribution even when the discount correction is applied.

**Handling/accounting:** Preserve `order_ts_raw`; derive a documented corrected event time for the affected channel/date range and validate it against purchase events by order ID. Keep any line that cannot be confidently resolved with an explicit reason rather than silently shifting it.

### 5. Storefront schema and meaning changed mid-history (high)

**Detection:** The legacy clickstream schema has `price_ghs` as double, nullable integer `customer_id`, unzoned `timestamp[us]`, and event labels `page_view`/`cart_add`. The platform schema has `price_pesewas` as integer, uses `customer_id=0` for anonymous events, has UTC-zoned event timestamps and `app_version`, and labels those events `view`/`add_to_cart`. Order `customer_id` is integer in older exports and string in later exports.

**Effect if missed:** A schema merge or inferred read can fail or misread values. Leaving event labels unmapped splits funnel counts; mixing GHS with pesewas creates 100x price errors; treating anonymous sentinel 0 as a shopper creates a false customer.

**Handling/accounting:** Read each source family with an explicit schema. Normalize amounts to decimal GHS, map event labels to common values, normalize anonymous IDs to null while retaining an anonymous flag, normalize customer IDs to a common string representation, and assign an explicit timezone policy. Preserve source schema/version metadata. Missing `app_version` in legacy rows is a source null, not a rejected row.

### 6. Event arrival date differs from event time; many tiny files (medium/high)

**Detection:** Legacy clickstream folders are partitioned by arrival month; platform files use `ingest_date`, and early platform exports through 2025-10-13 write 96 microbatch files per date. Events may arrive after they occurred.

**Effect if missed:** Filtering by folder date misses late events or assigns them to the wrong promotion day. Tiny files slow scans and create task overhead.

**Handling/accounting:** Use normalized `event_ts` for business windows and keep arrival/ingest date as lineage. Compact the curated table after ingestion; do not rewrite raw files. File count affects performance but is not a reason to discard rows.

### 7. Status is an export-time snapshot, not necessarily final (medium)

**Detection:** The generator emits `pending` statuses for some lines close to the monthly export date; the November re-export demonstrates later status changes.

**Effect if missed:** Filtering only `delivered`, or treating the first export status as final, can distort purchase/order counts. The brief does not define whether returned/cancelled orders should count toward the requested purchase and revenue metrics.

**Handling/accounting:** Retain latest status and status history. State the chosen business rule for cancellations/returns in the promotion report and show status counts so the rule is reviewable.

## Suspicious-looking values that should be retained

- Search events legitimately have no product and no price; those nulls are not malformed rows.
- Anonymous shoppers are represented by null in legacy files and zero in platform files; normalize the identity, but retain the events.
- `FREEGIFT` order lines can have zero price and zero discount; they are real lines and must not be dropped as invalid.
- Reseller lines use a designated reseller customer ID and can have large quantities; do not cap quantities or treat the customer as an ordinary shopper.
- Some orders have no promotion code even during a promotion. Promotion attribution cannot rely only on `promo_code`; use the defined time window and keep discount/correction logic auditable.
- July 12â€“13, 2025 are deliberately skipped by the generator during the platform cutover. Do not interpret the gap as zero shopper demand or fill it with synthetic activity; check event timestamps and adjacent late arrivals separately.

## Reconciliation contract for the pipeline

1. Record raw file, schema family, row count and byte count for every source file before transformation.
2. For clickstream, account for all 107,923,388 raw rows as canonical accepted events or a row-level reject/replay ledger. Deduplicate on `event_id`; the expected unique count is 107,493,893.
3. For orders, account for all 5,310,290 raw rows as canonical latest line versions or superseded revisions. Deduplicate on `(order_id, line_no)` using latest `exported_at`; expected canonical rows are 5,089,479.
4. Account for all 1,891 correction rows: 1,884 unique matched corrections, two repeated copies, and five unmatched refund requests. Preserve reason and before/after discount for each applied correction; retain unmatched requests with an explicit disposition.
5. Reconcile source, accepted, revised, corrected and disposition counts in a run manifest. Fail the batch if any raw row is unaccounted for or if the measured totals differ from these baselines without an explained source change.

The full build passed its aggregate clickstream and order reconciliation checks, and the Finance audit table's row dispositions and corrected-line totals were queried from Iceberg. The persistent per-file manifest is `work/source_inventory.json`, generated by `work/jobs/inventory_sources.py` from Parquet footers and CSV headers/records without modifying raw inputs. It records each of 9,257 files' relative path, source family, schema, row count, and byte size; totals are 113,236,843 rows and 2,156,991,958 bytes. Full-build and source-diagnosis evidence is in `work/build_summary_hashcheck_2026-12-15.json` and `work/reconciliation_summary.json`.
