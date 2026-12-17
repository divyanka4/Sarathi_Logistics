# Sarathi_Logistics
Databricks TET Practice Paper 3 

Name : Divya 

Candidate ID : 1368

Catalog Name : sarathi_exam

## Task 1 — Bronze ingestion (`01_bronze_ingestion`)

Nine bronze tables in `sarathi_exam.bronze`, one per landing source, each carrying `_source_file` and `_ingested_at`.

| Table | Source | Rows |
| --- | --- | --- |
| bronze.customers | structured/customers.csv | 12 |
| bronze.drivers | structured/drivers.csv | 40 |
| bronze.hubs | structured/hubs.csv | 8 |
| bronze.invoices | structured/invoices.csv | 456 |
| bronze.rate_cards | structured/rate_cards.csv | 205 |
| bronze.shipments | structured/shipments.csv | 511 |
| bronze.vehicles | structured/vehicles.csv | 50 |
| bronze.driver_changes | change_files/driver_changes_2026-11-15.csv + driver_changes_2026-11-29.csv | 17 |
| bronze.shipment_events | events/shipment_events_batch_01.json (line-delimited) | 1102 |

The seven structured CSVs are loaded with `read_files`; `driver_changes` and `shipment_events` are loaded with `COPY INTO`, which is idempotent per file — re-running a landed file adds nothing.

Bronze keeps rows exactly as they landed: `shipment_events` carries one line (EV0001625) that fails JSON parsing, retained with its `_corrupt_record` raw text. Duplicates and other quality issues are handled downstream in silver.

## Task 2 — Trusted shipments and tracking events (`02_silver_transformation`)

Reference date 2026-11-30, event delivery batch 1 (delivery period 2026-11-01 to 2026-11-10 IST).

### Trusted tables
| Table | Rows | Notes |
| --- | --- | --- |
| silver.shipments | 497 | One row per shipment; service level normalised to Express/Standard/Economy; hubs upper-cased; booking/promised times IST timestamps; weight in kg (grams converted) |
| silver.shipment_events | 1094 | One row per event; event type upper case; event time parsed to timestamp from Z/+05:30 source strings |
| silver.shipment_status | 497 | current_status (latest event type), last_event_ts, delivered_at (first DELIVERED), failed_attempts (DELIVERY_FAILED count) |

### Reconciliation
Raw rows = accepted + rejected (quarantined) + duplicates + unreadable.

**Shipments:** 511 raw = 497 accepted + 10 rejected + 4 duplicates + 0 unreadable → OK

| Rejection reason | Rows |
| --- | --- |
| weight not positive (2 × 0.0 kg, 1 × −12.0 kg) | 3 |
| origin and destination are the same hub | 2 |
| unknown customer (C099) | 2 |
| promised time not after booking time | 2 |
| unknown hub (origin XXX) | 1 |

**Tracking events:** 1102 raw = 1094 accepted + 3 rejected + 4 duplicates + 1 unreadable → OK

| Rejection reason | Rows |
| --- | --- |
| event time later than end of delivery period (Jan 2027) | 2 |
| shipment not in trusted shipments table (SL299002) | 1 |
| line could not be read (raw line kept) | 1 |

Rejected rows are kept with reason and source file in `silver.shipments_quarantine` and `silver.shipment_events_quarantine`.

### Shipments by current status
DELIVERED 134, DEPARTED_HUB 34, ARRIVED_HUB 13, DELIVERY_FAILED 4, OUT_FOR_DELIVERY 2, PICKED_UP 1, no events yet 309.

## Task 3 — Driver history dimension (`03_driver_history`)

Versioned driver dimension built from the driver master plus the change files, with an applied-change ledger in ops so that re-applying a file changes nothing.

**Design**

* `gold.drivers` — one row per driver version: a hub / vehicle / employment-type change creates a new version valid from its effective date; a phone change overwrites the phone on every version without creating a version; a no-op change creates nothing; changes are applied in effective-date order; a change dated earlier than the start of the driver's current version is rejected with a reason; a driver appearing first in a change file is added. `valid_to` is the exclusive end of a version; `is_current` marks the open version.
* `ops.driver_changes_applied` — ledger of applied changes; every run anti-joins against it, so a repeated run finds everything already applied.
* `ops.driver_change_run_log` — one row per run and file: rows, duplicates, drivers added, versions created, phone updates, no-effect, rejected, already-applied.
* `ops.driver_change_rejected` — rejected changes with the reason.
* `gold.event_driver_versions` — each event linked to the driver version valid at event time (IST boundaries).

**Run log** (rows = duplicates + drivers added + versions created + phone updates + no-effect + rejected + already-applied)

| Run | Change file | Rows | Dups | Added | Versions | Phone | No effect | Rejected | Already applied |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | 15 Nov | 10 | 1 | 1 | 6 | 1 | 1 | 0 | 0 |
| 2 (repeat) | 15 Nov | 10 | 1 | 0 | 0 | 0 | 0 | 0 | 9 |
| 3 | 29 Nov | 7 | 0 | 1 | 4 | 1 | 0 | 1 | 0 |
| 4 (repeat) | 29 Nov | 7 | 0 | 0 | 0 | 0 | 0 | 1 | 6 |

Runs 1 and 3 apply each file once (run 1 adds D041; run 3 adds D042 and creates versions for D005, D011, D012, D033, plus a phone update for D007); the repeat runs 2 and 4 prove idempotency — the dimension is unchanged and every applied change is reported as already applied. The rejected change (D020, effective 08 Nov, earlier than its current version's start of 12 Nov) is re-counted on every run because rejected changes are deliberately not ledgered. The run-3 log row for the 29 Nov file was corrected once: the original write had evaluated its aggregates lazily after the ledger append, so it misreported the run's own changes as already-applied (the aggregation was moved ahead of the append and run 4's rows were written correctly); the table now holds the classification shown above.

**Dimension**: 52 version rows / 42 current drivers. **Event links**: 512 events linked to a driver version, 0 unlinked.

**Deliveries per hub for hub-changing drivers** (credited to the home-hub version valid at event time):

| Driver | Deliveries by hub |
| --- | --- |
| D003 | PNQ 2 |
| D005 | DEL 2 |
| D011 | MUM 2 + CHE 2 |
| D020 | PNQ 3 |
| D033 | HYD 2 |

## Task 4 — Facts, dimensions, freight and invoice reconciliation (`04_facts_and_dim`)

As at reference date 2026-11-30. All model tables are in gold and read silver only; the driver dimension is Task 3's `gold.drivers` (reused, not rebuilt).

### Business model

| Table | Rows | Grain | Primary key |
| --- | --- | --- | --- |
| gold.dim_customers | 12 | one row per customer | customer_id |
| gold.dim_hubs | 8 | one row per hub | hub_code |
| gold.dim_vehicles | 50 | one row per vehicle | vehicle_id |
| gold.dim_dates | 33 | calendar, one row per IST date (2026-11-01 to 2026-12-03) covering every booking, promise, event, delivery and invoice date | date_key (yyyymmdd) |
| gold.drivers (Task 3) | 52 / 42 current | one row per driver version; valid_to exclusive, is_current marks the open version | driver_id + valid_from |
| gold.fact_shipments | 497 | one row per trusted shipment, with freight | shipment_id |
| gold.fact_shipment_events | 1094 | one row per trusted event | event_id |
| gold.rate_card_overlaps | 4 | pairs of overlapping rate rows | (pair of rate ids) |
| gold.invoice_reconciliation | 458 | one row per reconciliation case | none (natural key differs by category) |
| gold.delivery_performance_measures | 5 | the four measures plus total freight | measure |

Foreign keys (declared as informational constraints): fact_shipments → dim_customers, dim_hubs (origin/destination), dim_dates (booked/promised/delivered date keys); fact_shipment_events → fact_shipments, dim_dates, dim_hubs, dim_vehicles, gold.drivers (driver_id + driver_valid_from; null when the event has no driver). 19 primary/foreign-key constraints and 10 table descriptions in total.

### Freight

Chargeable weight = actual weight rounded up to a whole kilogram. The rate row is the one for the shipment's customer and service level whose weight band contains the chargeable weight (strictly above weight_from_kg, up to and including weight_to_kg) and which is valid on the IST booking date; where several rows are valid, the latest effective_from applies. Freight = max(min_charge, rate_per_kg × chargeable weight), rounded to 2 decimals.

* Every one of the 497 trusted shipments has a freight value (0 without a valid rate row).
* 5 shipments had more than one valid rate row — the latest effective_from was applied.
* **Total freight of trusted shipments: INR 393,516.00**

### Overlapping rate rows

4 overlapping pairs, all for customer C009 (Express). Each weight band has an old rate (valid to 15 Nov 2026) overlapping a new rate effective from 12 Nov 2026, so both are valid for bookings on 12–15 Nov; the freight rule takes the later effective_from (the new, higher rates).

| Weight band (kg) | Old rate row (per kg) | New rate row (per kg) |
| --- | --- | --- |
| 0–10 | R0133 (43.50) | R0134 (47.00) |
| 10–50 | R0135 (37.00) | R0136 (40.00) |
| 50–200 | R0137 (31.00) | R0138 (33.50) |
| 200+ | R0139 (26.00) | R0140 (28.00) |

Both carry a minimum charge of INR 450.

### Delivery performance measures (134 delivered shipments)

| Measure | Value |
| --- | --- |
| On-time delivery rate (delivered not after promised) | 89 / 134 = 66.42% |
| First-attempt delivery rate (no failed attempt) | 114 / 134 = 85.07% |
| Average delay (mean hours promised → delivered, late deliveries only) | 10.39 hours (45 late deliveries) |
| Expected freight (total freight of delivered shipments) | INR 106,139.50 |

### Invoice reconciliation (billed amounts exclude GST)

For each shipment the first invoice (by invoice date, then invoice number) is compared with the shipment's freight; later invoices for the same shipment are duplicates. |difference| ≤ INR 1 is MATCHED.

| Category | Cases | Amount (INR) |
| --- | --- | --- |
| MATCHED | 440 | 349,558 |
| UNDERBILLED | 6 | 8,573 |
| OVERBILLED | 5 | 10,468 |
| DUPLICATE_INVOICE | 3 | 1,875 |
| NOT_INVOICED (delivered on/before 26 Nov 2026, no invoice) | 2 | 1,300 |
| UNKNOWN_SHIPMENT (invoice for a non-trusted shipment) | 2 | 1,998 |

All 454 accepted invoices are classified exactly once (440 + 6 + 5 + 3 = 454).

### Verification

Independent re-checks run straight from silver and gold: fact grains match silver (497 / 1094), freight and the chosen rate rows reproduce from silver via SQL, the measures recompute from gold.fact_shipments, and every reconciliation category count matches an independent count — ALL CHECKS PASSED (16/16).
