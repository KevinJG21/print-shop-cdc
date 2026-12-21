# print-shop-cdc

A change data capture pipeline for a 3D printing shop's order database. SQL Server CDC
tracks every insert, update and delete in the shop's tables, and an hourly Airflow DAG moves
only what changed into a star schema in a separate warehouse database, keeping customer and
product history as SCD Type 2.

The shop data is simulated, modeled on my own print business (products, filament weights,
print times, sales channels). A simulator also keeps the source busy the way a real shop
would: new orders, orders moving from placed to delivered, cancellations, items removed from
orders, price changes, customers moving, accounts deleted. That gives the pipeline a steady
stream of changes to get right.

Stack: SQL Server 2022 (CDC, T-SQL stored procedures), Python, Apache Airflow 3, Docker, pytest, GitHub Actions.

```
 printshop (source, CDC on)          Airflow: print_shop_cdc (hourly)              shop_dw (warehouse)
 ┌───────────────────────┐          ┌──────────────────────────────────┐         ┌───────────────────────────────┐
 │ customers  products   │          │ simulate_shop_day  (demo only)   │         │ stg.*  one run's changes      │
 │ orders     order_items│──CDC────▶│ begin_load   heartbeat, LSN cut  │────────▶│ etl.usp_run_load (1 txn)      │
 │ cdc_heartbeat         │  change  │ extract x4   net changes → stg   │  bulk   │ dw.dim_customer   SCD2        │
 └───────────────────────┘  tables  │ load_warehouse                   │  copy   │ dw.dim_product    SCD2        │
                                    │ reconcile    source vs warehouse │         │ dw.fact_order     lifecycle   │
                                    └──────────────────────────────────┘         │ dw.fact_order_line            │
                                                                                 │ etl.watermark / load_log      │
                                                                                 └───────────────────────────────┘
```

## How a run works

1. **Wait for capture.** The CDC capture job reads the transaction log every few seconds, so
   changes committed a moment ago may not be in the change tables yet. The run bumps a
   counter in `dbo.cdc_heartbeat` and waits until that update shows up in its change table.
   The log is read in order, so everything committed before the heartbeat is captured too.
2. **Cut the window.** The warehouse keeps the last LSN it loaded in `etl.watermark`. This run
   reads from the next LSN up to `sys.fn_cdc_get_max_lsn()`. All four tables use the same
   upper LSN, so orders and their items always arrive together. With no watermark (first
   run, or `--full`) the run snapshots the tables instead.
3. **Extract.** For each table, `cdc.fn_cdc_get_net_changes_dbo_<table>` returns one row per
   key with its final state in the window and an operation (insert, update, delete). The rows
   go into `stg.<table>` with pymssql's bulk copy. In Airflow the four tables run in parallel.
4. **Load.** `etl.usp_run_load` applies staging in one transaction: dimensions first, then
   facts, then the watermark. If any step fails, nothing changes, including the watermark,
   and the next run retries the same LSN range.
5. **Reconcile.** Source and warehouse must agree on customer, product, order and line counts,
   total revenue and cancelled orders, plus integrity rules (one current row per customer,
   order totals equal the sum of their lines). Results are saved in `etl.reconciliation` and a
   mismatch fails the run.

## Modeling decisions

- **SCD Type 2 where history matters.** A customer's city and state, and a product's category,
  material and list price, get a new row when they change. Name, email and print settings are
  Type 1 and are corrected on every version. The SCD2 load is the classic two-step T-SQL
  pattern: a `MERGE` inserts new keys and closes changed rows, its `OUTPUT` captures which keys
  were closed, then an `INSERT` opens their new versions.
- **Effective dates come from the source.** `valid_from` is the source row's `updated_at`, not
  the time the pipeline ran, so a price change made at 8:15 is dated 8:15 even if it was loaded
  an hour later.
- **Point-in-time keys.** Each fact row points at the customer and product version that was
  current when the order was placed, so an order from before a price increase keeps the old
  list price, and an old order isn't moved to a customer's new state.
- **Two fact tables.** `fact_order_line` is the transaction grain (one row per item).
  `fact_order` is an accumulating snapshot: one row per order whose milestone dates (print
  started, shipped, delivered, cancelled) fill in as the order moves along.
- **Deletes.** A deleted customer or product is flagged `is_deleted` rather than removed,
  because facts still point at it. A deleted order line is removed from the fact table, and its
  order's totals are recalculated.
- **Net changes, not all changes.** Net changes collapse everything that happened to a row
  within one window into its final state. That's fine here because the order milestones are
  columns, so no step is lost. The trade-off: if a customer moves twice within one hour, the
  warehouse only sees the second address.
- **Full reload keeps history.** `run --full` snapshots the source again, but instead of
  rebuilding the warehouse it merges the snapshot on top, and anything missing from the
  snapshot is treated as deleted. SCD2 history survives.
- **CDC retention.** The cleanup job deletes change rows after 3 days by default. If the
  pipeline is down longer than that, the next run stops with `CdcGapError` instead of quietly
  skipping changes, and tells you to run `--full`.

One thing the snapshot can't recover is history from before the warehouse existed. After the
first load, 2,997 of 7,090 order lines show a list price different from what was charged,
because the products' first versions carry the price on the day of the snapshot, not the
prices of earlier months. Lines loaded through CDC afterward don't have that problem: 28 of
477 differ, and those are real sale discounts.

## Results

From a run on my machine (4 cores, 16 GB): 540 simulated days of history, one snapshot load,
then 30 more days with a CDC load after each.

| | |
|---|---|
| History seeded | 4,912 orders, 7,090 order lines, 3,724 customers, Jan 2025 to Jun 2026 |
| Snapshot load | 15,760 rows staged and loaded in 6 s |
| CDC loads | 30 runs, 2,108 changed rows in total (about 70 per run) |
| Changes handled | 1,212 order upserts (new orders and status changes), 353 new customer rows (277 new customers, 76 address changes as SCD2 versions), 4 deleted order lines, 23 deleted accounts |
| Run time | 1.5 to 5.3 s per CDC run, most of it waiting for the capture job; the load procedure itself takes under a second |
| Reconciliation | 310 of 310 checks passed across 31 loads |

## Running it

You need Docker (OrbStack, or Docker Desktop with Rosetta on Apple Silicon, since SQL Server
only ships an x86 image) and Python 3.12.

```bash
cp .env.example .env                 # then set SQL_PASSWORD
docker compose up -d sqlserver

python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt

python -m shop init                  # both databases, CDC on, warehouse tables and procedures
python -m shop seed --days 540       # 18 months of shop history
python -m shop run                   # first run: snapshot
python -m shop simulate --days 3     # three more shop days
python -m shop run                   # CDC: only the changes from those three days
python -m shop status                # watermark, recent loads, row counts
```

To run it on a schedule, start Airflow too: `docker compose up -d`, open
http://localhost:8080, and unpause `print_shop_cdc`. Each run simulates one shop day and loads
it. Trigger with `simulate_days = 0` to run the pipeline on its own, or `full_reload = true` to
resync from a snapshot.

The warehouse has a few reporting views in `rpt`: monthly sales with month-over-month growth,
fulfillment times (median and 90th percentile days to ship) and cancellations, and every price
change with units sold per day before and after it.

## Tests

```bash
pytest tests/unit            # no database needed
pytest tests/integration     # needs the SQL Server container running
```

The integration tests create their own databases, seed 45 days, and then check specific cases
end to end: a customer move creates a second version and old orders keep the old one, an email
change doesn't, a price change versions the product and lines get the price in effect when they
were ordered, a removed order item leaves the fact table and the order total follows, a failed
load rolls back both the data and the watermark, a run with no changes changes nothing, a full
reload keeps history and catches deletes, and purged CDC data is detected. GitHub Actions runs
lint, both test suites against a SQL Server service container with SQL Agent on, and checks
that the DAG parses in the Airflow image.

## Layout

```
sql/source/       shop schema, CDC setup
sql/warehouse/    control, staging and star schema tables; load procedures; reporting views
shop/cdc.py       heartbeat, LSN window, reading net changes
shop/warehouse.py load log, staging (bulk copy), calling the load procedure
shop/reconcile.py source vs warehouse checks
shop/pipeline.py  one run as plain functions, shared by the CLI and the DAG
shop/simulate.py  the shop simulator
dags/             the Airflow DAG
data/seed/        product catalog and cities the simulator draws from
```
