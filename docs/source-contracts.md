# CDEBite source contracts

These working contracts separate observed source metadata from proposed ingestion rules. A key check applies to the rows visible at the time of the query. Repeat it for each extract.

## PostgreSQL

On 23 December 2026 the source role could see all six expected tables and all 59 documented column names. The [column comparison](../src/cdebite/profile_sources.py) found 61 visible columns in total. A separate read-only query on each table confirmed access to the fields checked below.

| Table | One row represents | Candidate key | Documented / visible columns | Proposed change tracking |
|---|---|---|---:|---|
| `couriers` | A courier | `courier_id` | 6 / 6 | Compare snapshots by key and row hash |
| `order_items` | A line on an order | `order_item_id` | 8 / 8 | Compare snapshots by key and row hash |
| `orders` | An order | `order_id` | 16 / 18 | Revisit an overlapping `updated_at` window |
| `payments` | A payment attempt | `payment_id` | 10 / 10 | Revisit an overlapping `updated_at` window |
| `restaurants` | A restaurant | `restaurant_id` | 11 / 11 | Revisit an overlapping `updated_at` window |
| `users` | A customer account | `user_id` | 8 / 8 | Revisit an overlapping `updated_at` window |

**Delivery locations.** PostgreSQL reports `orders.delivery_latitude` and `orders.delivery_longitude` as nullable `numeric` fields, declared as `numeric(9,6)`. Both are absent from the brief. Retain them in restricted raw storage for potential delivery analysis. Keep missing coordinates null and publish aggregate results only.

### Read-only sample results, 23 December 2026

The profiler limited each query to 1,000 visible rows before counting. The six samples covered 4,270 rows. Only aggregate counts left PostgreSQL.

| Table | Rows checked | Null keys | Repeated keys | Timestamp checked | Null timestamps |
|---|---:|---:|---:|---|---:|
| `couriers` | 150 | 0 | 0 | `created_at` | 0 |
| `order_items` | 1,000 | 0 | 0 | `created_at` | 0 |
| `orders` | 1,000 | 0 | 0 | `updated_at` | 0 |
| `payments` | 1,000 | 0 | 0 | `updated_at` | 0 |
| `restaurants` | 120 | 0 | 0 | `updated_at` | 0 |
| `users` | 1,000 | 0 | 0 | `updated_at` | 0 |

All 1,000 sampled orders had both delivery coordinates. Zero had just one coordinate and zero lacked both. Verify coordinate ranges before calculating distances.

Repeated keys count occurrences after the first within each table. A payment retry with a new `payment_id` can share an `order_id` with an earlier attempt. Four tables reached the sample cap and the queries had no guaranteed order. Validate totals, key uniqueness and timestamp reliability across complete extracts before relying on them for reconciliation.

### Orders profile and first extraction window

On 23 December 2026, a separate read-only aggregate query covered all 15,500 orders visible to the source role. These results extend the earlier 1,000-row sample.

| Check | Observed result |
|---|---|
| `order_id` | UUID, 15,500 distinct values, zero nulls and zero repeats |
| `updated_at` | Timestamp with time zone, zero nulls |
| Earliest visible update | 2026-10-01 00:36:12 UTC |
| Latest visible update | 2026-11-01 00:59:01 UTC |

**First batch.** Include updates from 1 October 2026 at 00:00 UTC up to, but excluding, 2 November 2026 at 00:00 UTC. Ending at the start of 1 November would miss at least one observed update. The bounds cover whole UTC days and include every observed update. The update range alone cannot establish when the orders were placed. Use `placed_at` and the Lisbon business calendar for reporting order dates.

The planned extraction uses this filter and sort order. Bind both parameters as timezone-aware UTC values.

```sql
WHERE updated_at >= %(start_utc)s
  AND updated_at <  %(end_utc)s
ORDER BY updated_at, order_id
```

An update exactly at the upper boundary belongs to the next interval. The UUID gives a stable order when timestamps tie. The 15,500 rows are a reference count for the profiled snapshot. Recount the selected interval in the same consistent snapshot as the extract, then reconcile that count with the files and batch manifest. Keep the last committed checkpoint until publication succeeds. Reprocess an overlap on subsequent runs and reconcile by key to handle late changes.

**First batch, 25 December 2026.** Batch `20261001T000000Z_20261102T000000Z_r1` extracted this window from one read-only repeatable-read snapshot. The snapshot count, the rows written and an independent read-back of the stored Parquet all gave 15,500 rows and 15,500 distinct non-null `order_id` values. The stored update range matched the profile, the rows kept the contract's sort order, and a retry reused the committed batch without writing. The declared types were `uuid` for the four identifiers, `character varying` for `promo_code` and `order_status`, `numeric(10,2)` for the four amounts, `numeric(9,6)` for both coordinates and `timestamp with time zone` for all six timestamps. Parquet keeps the amounts and coordinates as exact decimals, the identifiers as UUID text and the timestamps in UTC.

## S3 event feeds

The October 2026 profile covered all 62 files counted in the original inventory. The sizes below come from the object listing.

| Feed | Expected row and key | Inventory | Proposed change tracking |
|---|---|---|---|
| `app_events` | One event per `event_id` | 31 files, 6,731,213 bytes | Compare object versions or checksums with the previous manifest. Validate JSON before extracting properties. |
| `driver_gps_pings` | One source receipt. Several receipts may share a `ping_id`. | 31 files, 7,471,147 bytes | Compare object versions or checksums. Retain all receipts and accept one consistent observation per ID. |

### Parquet footers for 1 October 2026

The [S3 profiler](../src/cdebite/profile_s3.py) read the footer of `part-000.snappy.parquet` in each feed. These figures apply to those two files only. Both matched the documented data field names. The date fields `year`, `month` and `day` come from the S3 path. Preserve the path and derive the partition date during loading.

| Feed | Rows in part | Fields in file | Row groups | Compression |
|---|---:|---:|---:|---|
| `app_events` | 2,499 | 13 | 1 | Snappy |
| `driver_gps_pings` | 2,650 | 12 | 1 | Snappy |

| Arrow type | App events | Driver GPS pings |
|---|---|---|
| `large_string` | `event_id`, `session_id`, `user_id`, `order_id`, `restaurant_id`, `event_name`, `promo_code`, `device_platform`, `app_version`, `city`, `event_properties` | `ping_id`, `courier_id`, `order_id`, `courier_status` |
| `timestamp[us, tz=UTC]` | `event_timestamp`, `ingested_at` | `ping_timestamp`, `received_at` |
| `double` | — | `latitude`, `longitude`, `speed_kmh`, `heading_deg`, `accuracy_m` |
| `int64` | — | `battery_pct` |

### October 2026 profile

The [monthly profiler](../src/cdebite/profile_s3.py) examined **157,563 rows** across both feeds. Each had one nonempty file for each of the 31 calendar dates. All files matched the ordered names and Arrow types recorded on 1 October. No paths were malformed and no rows were skipped.

| Measure | App events | Driver GPS pings |
|---|---:|---:|
| Rows | 77,490 | 80,073 |
| Distinct nonblank IDs | 77,490 | 79,241 |
| Missing IDs | 0 | 0 |
| Occurrences after the first for an ID | 0 | 832 |
| Missing timestamp pairs | 0 | 0 |
| Negative delays | 0 | 0 |
| Delays over 24 hours | 0 | 0 |
| Maximum delay | 30 seconds | 12 seconds |

**Event properties.** All 77,490 text values parsed as JSON objects. No values were null, blank, malformed or another JSON type. Preserve the original text in raw storage and validate the required keys and types before using individual properties in a funnel model.

**Arrival delays.** The maxima measure `ingested_at - event_timestamp` and `received_at - ping_timestamp`. The file publication time remains unknown. At this inventory size, plan to list both prefixes each run, compare against the previous manifest and process new or changed objects even when their partition date is old. Keep source row delays separate from file discovery.

### GPS receipts and observations

The October comparison grouped the 80,073 rows by `ping_id` across all 31 daily files. It found 832 IDs with repeats and 832 extra receipts. Each of those IDs therefore appeared exactly twice. The only field that differed in each pair was `received_at`. There were no exact row copies, conflicting readings or IDs repeated across partition dates. The pattern is consistent with retries. The source does not identify their cause.

| October GPS group | Distinct IDs | Source rows | Expected analytical observations |
|---|---:|---:|---:|
| Received once | 78,409 | 78,409 | 78,409 |
| Received twice at different times | 832 | 1,664 | 832 |
| **Total** | **79,241** | **80,073** | **79,241** |

**Transformation rule.** Keep every receipt in the raw files. Load each active file version once into the restricted landing relation. Compare all observation fields across partitions before accepting a ping. A full-row `SELECT DISTINCT` would retain both receipts in every pair because their receipt times differ.

1. [Stage GPS readings](../dbt/models/staging/stg_gps_readings.sql) by grouping the eleven fields other than `received_at`. Keep the earliest and latest receipt times and the number of source rows. If an ID has conflicting observations, flag every version for review. Also flag missing IDs or timestamps.
2. [Select accepted pings](../dbt/models/intermediate/int_gps_pings.sql) at one row per valid `ping_id`. Use `ping_timestamp` for the observation time and `first_received_at` for initial arrival delay. Keep `last_received_at` and `repeat_count` for audit. Restrict both models because they contain precise coordinates.
3. [Reconcile source rows](../dbt/tests/assert_gps_row_balance.sql) against accepted pings, extra receipts for those pings and all rejected source rows. October's expected balance is **80,073 = 79,241 + 832 + 0**.

The [local SQL tests](../tests/test_gps_deduplication.py) exercise this distribution and additional failure cases using synthetic data. The warehouse result remains to be verified against the landed data.

## Private Google Sheets

The owner copied the four trackers and reported their headers. Confirm tab names, row counts, types and keys through the reader. For each tracker, preserve a snapshot with the original header order and compare content hashes on subsequent reads.

| Source name | Expected row and key | Check before joining |
|---|---|---|
| `courier_shifts_incentives` | One shift per `shift_id` | Check overlapping shifts and pay periods per courier. |
| `marketing_campaigns_promos` | One offer per `campaign_promo_id` | Check code reuse across dates and cities. |
| `restuarant_commission_contracts` | One contract per `contract_id` | Preserve the original spelling in source metadata. Check overlapping effective periods per restaurant. |
| `support_refunds_disputes` | One ticket per `ticket_id` | Identify settled refunds and aggregate eligible amounts by order. |
