# Interview walkthrough

How to explain this project, part by part, and what to say when the questions get harder. It is written to be read once before an interview, not memorised.

The one thing to get right: this is a project you built to practise specific problems. Say that. "I built it to work through idempotency and late data properly" is a stronger opening than implying it is production experience, and it is the version you can defend under follow-up questions.

## The thirty-second version

> A batch pipeline over synthetic retail order events. Airflow runs it daily. Spark reads JSONL events, cleans and dedupes them to one row per order, writes to a staging zone, a validation gate checks the result, and only then does it get swapped into a Parquet table partitioned by business date. The whole thing is idempotent, so a retry or a rerun over an old date is safe, and there are tests that prove that rather than assume it.

Then stop. Let them pick the thread.

## 1. Why event time and not ingest time?

**They ask:** "Why is your partition key the event date?"

**Answer:** Because late data is normal. The feed delivers about 3% of events one to three days after the business date they belong to. If I partitioned by ingest date, those events would land in the wrong day permanently, and fixing it would be a manual migration. Partitioning by event date makes a rerun and a late-data correction the same operation: I reprocess the date and it picks up everything that has landed since.

**The tradeoff to name before they do:** every run scans the full landing zone. That is cheap at this size and it is exactly what I would change at higher volume, with an incremental read plus a merge.

## 2. How do you know a rerun does not double-count?

**They ask:** "What happens if the task runs twice?"

**Answer:** Nothing changes, and there are two mechanisms behind that. The transform recomputes the partition from the immutable landing zone, so it does not depend on what the previous run did. And the publish replaces the partition rather than appending to it.

Then give them the proof instead of the claim: a test runs the same date twice and asserts the row count and a content checksum are identical, and another test re-lands a batch the feed already delivered and asserts the table is unchanged.

**The follow-up they like:** "What if two runs execute at the same time?" Airflow is configured with `max_active_runs=1`, so two runs cannot swap the same partition concurrently. That is a scheduling-level guard, not a database-level one, which is the honest weakness, and it is why a table format with transactions is the next step.

## 3. What is your dedupe rule and why that order?

**They ask:** "You have several events per order. How do you pick one?"

**Answer:** Order by `event_time` descending, then `ingested_at` descending, then `event_id` descending, and take the first. Each key has a job. `event_time` picks the newest business fact. `ingested_at` breaks ties when two copies claim the same event time, preferring the last one to arrive. `event_id` makes the result stable when even those tie.

**Why it matters, said out loud:** a dedupe rule that depends on file order is not deterministic, and a non-deterministic rule cannot be idempotent. That is the connection interviewers are listening for.

## 4. What happens to bad data?

**They ask:** "What do you do with a null `order_id`? Or a negative quantity?"

**Answer:** Two different things, on purpose. A row I cannot interpret, like a missing key or an unparseable timestamp, goes to a quarantine zone with a reason and is counted in the manifest. A row I can interpret but that breaks a business rule, like a negative quantity, fails the run.

The principle: if I cannot tell what the row means, quarantine and keep going. If I can tell and it is wrong, stop. Filtering the second kind out quietly turns a loud problem into a wrong revenue number that nobody notices for a month.

## 5. What does the validation gate actually protect?

**They ask:** "Isn't the transform enough?"

**Answer:** No, and the gate checks what was *written*, not what was in memory: it reads the staging partition back from disk. So a bug in the write, a wrong column, a lost partition, is caught. The checks are schema contract, non-empty partition, unique keys, no nulls in keys, positive quantity, non-negative price, allowed currency, non-negative amount, and all rows in the right date.

Two details worth adding: every metric comes from a single aggregation, so the gate costs one pass rather than one job per rule. And every result, pass or fail, goes into the manifest, so quality is auditable later.

## 6. What is write-audit-publish and why did you use it?

**They ask:** "Why the staging zone? Why not write straight to the table?"

**Answer:** Because a failed run must not be visible to readers. The transform writes to staging, validation checks it there, and only a partition that passed is swapped in. A failure leaves the previous good partition untouched, and there is a test asserting exactly that.

## 7. Where is this not production-ready?

Say this before they find it. It buys credibility:

* the partition swap is remove-then-rename, not atomic. A reader can see the partition missing for a moment. Delta or Iceberg fixes that with a commit log;
* `max_active_runs=1` is what keeps concurrent runs from colliding, which makes backfills serial;
* the checksum helper collects every row hash into one task. It is a verification tool, not something that scales;
* the landing zone is a local directory globbed on every run;
* there is no schema evolution, no monitoring integration, and no cost model.

## 8. What would you change at ten times the data?

**They ask:** "What breaks first?"

**Answer, in order of what actually breaks:**

1. **The full landing-zone scan.** Every run reads everything. Move to reading only new files, `MERGE` into the target, and keep a full recompute as a reconciliation job that proves the incremental path is right. The reconciliation job is the part people skip and later regret.
2. **The partition swap.** A table format gives an atomic commit, so no window and no manual bookkeeping.
3. **The dedupe window.** A window over every event for an order gets expensive. Keep the latest event per order in a compacted table and apply only new events.
4. **Small files.** One file per daily partition becomes millions of tiny files. Add compaction with a target file size.
5. **The checksum.** Per-file checksums or a table snapshot id instead of collecting hashes into one task.
6. **The landing zone.** Files on local disk become an object store with a manifest, or Kafka with CDC. The event-time contract and the dedupe rule survive that change. The file globbing does not.
7. **Data quality as a system.** Checks move into something with history and alerting, and quarantine becomes a monitored table with thresholds.
8. **Cost.** Autoscaling, spot workers for the shuffle-heavy stages, partition pruning, and backfills that respect partition-level concurrency.

**The trap to avoid:** do not answer "I'd use Spark on a bigger cluster". Ten times the data changes the design, not just the size, and the interviewer is testing whether you know which decisions were size-dependent.

## Questions to ask them

Good ones, because they show you think about the operational side:

* How do you handle a late-arriving correction that changes a number a dashboard already showed?
* Who owns a data quality failure at 2am, and what do they actually do with it?
* How do you decide when a full recompute is cheaper than an incremental path?

## If they ask what you would add next

Say the smallest honest thing: an incremental read path with a reconciliation job, and a Delta or Iceberg target so the publish is atomic. Both are changes to what is already there, not a new project, and both are testable with the same idempotency tests.
