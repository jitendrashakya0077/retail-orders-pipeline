# retail-orders-pipeline

A batch data pipeline over synthetic retail order events: Airflow for orchestration, PySpark for the transform, Parquet partitioned by business date as the warehouse, and a validation gate between the two.

I built this to work through the parts of batch data engineering that are easy to get wrong and hard to notice: the same event arriving twice, an event arriving two days late, a rerun after a failure, and a bad row that quietly becomes a wrong revenue number.

Everything in it runs on one laptop. No cloud account, no paid service, and no real company data: the events come from a seeded generator, so the numbers are reproducible from the seed alone.

```
raw JSONL landing  ->  PySpark clean + dedupe  ->  staging  ->  validation gate  ->  warehouse (Parquet, dt=YYYY-MM-DD)
      (append-only)         (event-time filter)     (parquet)     (fails the run)         (partition swap)
```

## Quickstart

Requires Python 3.10+ and Java 11 (PySpark needs a JVM).

```bash
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
export PYTHONPATH=src

python -m retail_pipeline.cli demo --days 3        # generate 3 days and publish them
python -m retail_pipeline.cli verify              # re-check every published partition
pytest                                            # unit, integration and idempotency tests
```

`demo` writes under `./data`. To use another location pass `--root /path/to/data` or set `RETAIL_PIPELINE_HOME`.

Other commands:

```bash
python -m retail_pipeline.cli generate --start 2026-12-01 --days 5 --orders 500
python -m retail_pipeline.cli run --date 2026-12-03
python -m retail_pipeline.cli backfill --start 2026-12-01 --end 2026-12-31
```

Exit code is 2 when a validation check fails, so a scheduler marks the run red instead of publishing bad data.

### With Airflow

```bash
pip install "apache-airflow==2.9.3" \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-2.9.3/constraints-3.10.txt
export AIRFLOW_HOME=~/airflow
airflow db migrate
airflow dags list                       # retail_orders_daily
airflow dags backfill retail_orders_daily -s 2026-12-01 -e 2026-12-05
```

The DAG is a thin wrapper: it decides *when* and in *what order*, and calls the same functions the CLI calls. That is deliberate. Orchestration code that contains transformation logic can only be tested by running Airflow, and then it is never really tested.

## Putting it on GitHub

The repo is meant to be published as your own work, with your own commit history. There is nothing to backdate and nothing to copy:

```bash
git init
git add .
git commit -m "Batch pipeline: Airflow, PySpark, partitioned Parquet, validation gate"
git branch -M main
git remote add origin git@github.com:<your-username>/retail-orders-pipeline.git
git push -u origin main
```

`data/` is gitignored, so no generated output goes up. CI runs on the first push.

## Layout

```
dags/retail_orders_daily.py        Airflow DAG: land -> transform -> validate -> publish
src/retail_pipeline/
  config.py                        zone layout, one root for everything
  generate_data.py                 seeded synthetic event generator
  transform.py                     read, parse, quarantine, dedupe, enrich, write staging
  validations.py                   the checks, and the error they raise
  publish.py                       partition swap, manifests, content checksums
  pipeline.py                      orchestration as plain functions (used by CLI and DAG)
  cli.py                           generate / run / backfill / verify / demo
tests/                             unit, end-to-end, idempotency, late data, CLI, DAG
```

Zones under the pipeline root:

| Zone | Path | Contents |
| --- | --- | --- |
| Landing | `raw/events/ingest_date=YYYY-MM-DD/batch-*.jsonl` | append-only, one file per delivered batch |
| Staging | `staging/orders/dt=YYYY-MM-DD/` | output of the transform, before validation |
| Warehouse | `warehouse/orders/dt=YYYY-MM-DD/` | what readers query, one row per order |
| Quarantine | `quarantine/orders/dt=YYYY-MM-DD/` | rows that could not be interpreted, with a reason |
| Reports | `reports/orders/dt=YYYY-MM-DD/` | transform stats, check results, manifest |

## The data

Each event is one fact about one order: `event_id`, `order_id`, `event_type` (`created`, `updated`, `cancelled`), `event_time`, `ingested_at`, and the order attributes (customer, store, sku, quantity, unit price, currency, payment method, channel).

The generator injects what a real feed does:

* **redelivery**: the same `event_id` twice, because upstream delivery is at-least-once;
* **revisions**: an order is created, then updated, then sometimes cancelled;
* **late data**: about 3% of events land one to three days after the business date they belong to;
* **unparseable rows**: a missing `order_id` or a timestamp in the wrong format.

The served table has one row per order: the latest event for it. That is the whole reason the dedupe exists.

One consequence worth knowing before you read the numbers: an order sits in the partition of its **latest** event, so the table holds each order exactly once and summing revenue across partitions is safe. A day's row count is therefore "orders whose last change happened that day", not "orders created that day". The alternative, a daily snapshot where an order appears on every day it was touched, is easier to explain per day but double-counts if you sum across days.

## Design decisions and the tradeoffs behind them

### 1. Partition by event time, not ingest time

`dt` is derived from `event_time`. A DAG run for 2026-12-01 reads the entire landing zone and filters to events whose business date is 2026-12-01, no matter when they arrived.

The alternative is to partition by ingest date, which is cheaper (you only read yesterday's drop) but means a late event lands in the wrong day forever, and correcting it is a manual migration. With event-time partitioning, **backfill and late data are the same operation**: rerun the date and it picks up everything that has landed since.

The cost is real: every run scans the full landing zone. That is fine at this scale and it is the first thing I would change at higher volume (see below).

### 2. One row per order, decided by a deterministic rule

The feed is at-least-once, so a row cannot be trusted to be unique. Dedupe keeps the first row per `order_id` after ordering by `event_time` descending, then `ingested_at` descending, then `event_id` descending.

Each key in that ordering earns its place. `event_time` picks the newest business fact. `ingested_at` breaks the tie when two copies claim the same event time, and prefers the copy that arrived last. `event_id` makes the outcome stable even when the previous two tie, so the same input always produces the same output instead of depending on file order. A dedupe rule that is not deterministic is not idempotent, and this pipeline's whole contract is idempotency.

### 3. Two kinds of bad data, two different responses

* **Unparseable** rows (no `order_id`, a timestamp that will not parse, an unknown `event_type`) go to a quarantine zone with a reason, and are counted in the manifest. Dropping them silently is how a feed breaks for a week before anyone notices.
* **Semantically invalid** rows (negative quantity, negative price, a currency outside the allowlist) fail the run. These parse fine, so they mean either a bug in this pipeline or a change upstream. Filtering them out would turn a loud problem into a quiet wrong number.

The rule I use: if I cannot tell what the row means, quarantine it and keep going. If I can tell what it means and it is wrong, stop.

### 4. Write, audit, publish

The transform writes to `staging/`, never to the table readers query. Validation reads the staging partition back **from disk** and checks that, not the in-memory DataFrame, so a bug in the write itself is caught. Only then does `publish.py` swap the partition into the warehouse.

So a failed run leaves the previous good partition exactly where it was. There is a test for that (`test_validation_failure_fails_loudly_and_keeps_the_last_good_partition`).

### 5. Idempotency, proven rather than assumed

A rerun has to be safe, because retries are automatic and backfills are routine. Three things make that true:

1. the transform reads the immutable landing zone and recomputes the partition from scratch, so it does not depend on what the previous run did;
2. the publish **replaces** the partition instead of appending to it;
3. the dedupe rule is deterministic.

The tests assert it rather than argue it: a second run over the same date produces the same row count and the same content checksum, and re-landing a batch the feed already delivered changes nothing.

### 6. The validation gate

One Spark aggregation computes every metric, then each rule is evaluated against it, so the gate costs one pass instead of one job per rule:

| Check | Catches |
| --- | --- |
| `schema_contract` | a column disappearing from the served contract |
| `partition_not_empty` | an upstream outage that produced zero rows |
| `unique_order_id` | a broken dedupe rule |
| `no_null_order_id`, `no_null_customer_id` | key loss in the transform |
| `positive_quantity`, `non_negative_price` | bad arithmetic or a bad feed |
| `allowed_currency` | an unexpected currency code |
| `non_negative_amount` | a derived column computed wrong |
| `partition_date_matches` | rows leaking into the wrong date |

Every result is written to the manifest, passing or failing, so a run's quality is auditable after the fact.

### 7. Manifests and an input fingerprint

Each published partition has a manifest: row count, gross revenue, orders by status, transform stats (events scanned, rows quarantined, events superseded by dedupe), every check result, the content checksum, and a fingerprint of the landing zone.

The fingerprint exists to answer one question cheaply: has anything arrived since the last successful publish? With `--skip-if-unchanged`, an unchanged date is skipped instead of recomputed. It is deliberately coarse, file names and sizes, because hashing every file on every run would cost more than the transform it avoids.

### 8. Where the atomicity is missing, on purpose

The partition swap is `rmtree` of the old partition, then a rename of the new one. On a plain filesystem that is not atomic: a reader can see the partition disappear for a moment. It happens last, after validation, and readers tolerate it here.

Making it genuinely atomic means a table format with a commit log: Delta Lake, Apache Iceberg, or Hudi. I left that out because it adds a dependency and hides the problem this repository is about. It is the first change I would make in production, and the walkthrough explains why.

### 9. Airflow does orchestration only

`catchup=True`, `max_active_runs=1`, and two retries with exponential backoff. Every task is idempotent, which is what makes the retries safe rather than dangerous. `max_active_runs=1` stops two runs from swapping the same partition at once; the price is that a backfill is serial, which is acceptable at this volume and is another reason for a transactional table format.

Validation is its own task, not a function call inside the transform, so a data quality failure shows up in the Airflow UI as a failed validation task with its checks in the log, not as a mysterious transform failure.

## Tests

```bash
pytest                                    # everything except the DAG test if Airflow is absent
pytest tests/test_pipeline.py -v          # the behaviours that matter
```

What they cover:

* the generator is reproducible: same seed, byte-identical files;
* dedupe keeps the newest event and collapses redeliveries;
* unparseable rows are quarantined with the right reason;
* a published date has exactly one row per order;
* **a rerun does not double-count** (same rows, same checksum);
* **a redelivered batch changes nothing**;
* **a late event lands in its business date**, not its ingest date;
* a validation failure fails the run and leaves the last good partition untouched;
* `--skip-if-unchanged` skips only when nothing new arrived;
* the CLI runs end to end in a fresh process, and the DAG parses with the retry and ordering properties it depends on.

## What I would change at ten times the data

Ten times the data is not ten times the same pipeline, and the honest answer is that several decisions here stop being right:

1. **Stop recomputing a whole date from the full landing zone.** That scan is the first thing to go. Move to an incremental read of new files only, with a `MERGE` into the target table, and keep a periodic full-recompute as a reconciliation job that proves the incremental path is still correct.
2. **Use a table format.** Delta or Iceberg gives an atomic commit, `MERGE`, time travel and cheap partition replacement. That removes the swap window and the manual partition bookkeeping.
3. **Change the dedupe from batch-window to key-level.** At higher volume a window over every event for an order gets expensive; keep the latest event per order in a compacted table and apply only new events to it.
4. **Compact the small files.** Daily partitions written as one file each is fine now; at volume the table becomes millions of tiny files and query planning suffers. Add a compaction job and target a file size.
5. **Move the checksum out of one task.** `partition_checksum` collects every row hash into a single task. It is a test and verification helper, and at scale it would be replaced by per-file checksums or a table-format snapshot id.
6. **Stream the landing zone.** JSONL files on a local disk become an object store with a manifest, or Kafka with a CDC source. The event-time contract and the dedupe rule survive that change; the file globbing does not.
7. **Make data quality a first-class artefact.** Checks move into something with history and alerting (dbt tests, Great Expectations, Soda), and the quarantine zone becomes a monitored table with thresholds instead of a directory.
8. **Watch cost, not just correctness.** Autoscaling clusters, spot instances for workers, partition pruning, and a scheduler that runs one backfill at a time per partition are what keep the bill sane.
9. **Schema evolution.** Right now the schema is a fixed contract and an extra field is ignored. A real feed adds fields, so the contract needs versioning and a compatibility test in CI.

## The same design on AWS

I ran this locally, not on AWS, so this is a mapping of the same design onto managed services rather than a claim about having built it there:

| Here | On AWS |
| --- | --- |
| `raw/events/ingest_date=*/batch-*.jsonl` | S3 prefix, one object per delivered batch, lifecycle rule to cold storage |
| `transform.py` run by Airflow's PythonOperator | AWS Glue job or EMR Serverless running the same PySpark, deployed from the same module |
| `warehouse/orders/dt=*` | S3 prefix in Parquet, catalogued in Glue, queried with Athena (or Redshift Spectrum for the warehouse team) |
| `dags/retail_orders_daily.py` | The same DAG on MWAA |
| `validations.py` | Glue Data Quality rules or dbt tests, with the same fail-the-run semantics |
| `reports/orders/dt=*/manifest.json` | A DynamoDB or Glue catalog entry, so the run history is queryable instead of a file tree |
| `--skip-if-unchanged` fingerprint | S3 object listing with `LastModified`, or an SQS event per delivery |

What changes there: S3 has no rename, so the partition swap becomes a `MERGE` into a Delta or Iceberg table, or a manifest-driven read. That is the one part of the design that does not transfer as written, and it is worth saying out loud in an interview.

## Honest limitations

* Local single-node Spark. Nothing here has been run at volume, and the performance claims are expectations, not measurements.
* The synthetic data is synthetic. It has the shape of a real feed, not its distribution.
* No schema evolution, no streaming, no cloud storage, no monitoring integration.
* The atomicity gap in the partition swap is real and documented above rather than hidden.

## License

MIT. See `LICENSE`.
