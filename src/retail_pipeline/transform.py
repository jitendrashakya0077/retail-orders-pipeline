"""The Spark half of the pipeline: read the landing zone, clean, dedupe, enrich.

Ordering rule that matters: an order is represented by a stream of events, so
the table we serve has exactly one row per order - the latest event for it,
decided by event time, then ingest time, then event id as a stable tie-break.
"""
from __future__ import annotations

import glob
from dataclasses import dataclass, field
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window

EVENT_TYPES = ("created", "updated", "cancelled")
ALLOWED_CURRENCIES = ("INR",)

# The contract with the upstream feed. Anything that does not fit this shape is
# either null (and quarantined) or missing (and null).
EVENT_SCHEMA = T.StructType(
    [
        T.StructField("event_id", T.StringType()),
        T.StructField("order_id", T.StringType()),
        T.StructField("event_type", T.StringType()),
        T.StructField("event_time", T.StringType()),
        T.StructField("ingested_at", T.StringType()),
        T.StructField("status", T.StringType()),
        T.StructField("customer_id", T.StringType()),
        T.StructField("store_id", T.StringType()),
        T.StructField("sku", T.StringType()),
        T.StructField("quantity", T.IntegerType()),
        T.StructField("unit_price_cents", T.IntegerType()),
        T.StructField("currency", T.StringType()),
        T.StructField("payment_method", T.StringType()),
        T.StructField("channel", T.StringType()),
    ]
)

SERVED_COLUMNS = [
    "order_id",
    "order_date",
    "status",
    "is_cancelled",
    "customer_id",
    "store_id",
    "sku",
    "quantity",
    "unit_price_cents",
    "gross_amount_cents",
    "currency",
    "payment_method",
    "channel",
    "last_event_type",
    "last_event_time",
    "last_ingested_at",
    "event_id",
    "source_file",
]

TIMESTAMP_FORMAT = "yyyy-MM-dd'T'HH:mm:ss'Z'"


def build_spark(app_name: str = "retail-orders-pipeline", shuffle_partitions: int = 8, warehouse_dir: Path | None = None) -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        # UTC everywhere: event timestamps are UTC in the feed, and a partition
        # boundary must not move when a worker's local timezone changes.
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.maxResultSize", "256m")
    )
    if warehouse_dir is not None:
        builder = builder.config("spark.sql.warehouse.dir", str(warehouse_dir))
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def raw_files(raw_root: Path) -> list[str]:
    """Every landed batch file, newest directory last. Sorted for reproducible plans."""
    return sorted(glob.glob(str(Path(raw_root) / "ingest_date=*" / "*.jsonl")))


def read_raw(spark: SparkSession, raw_root: Path) -> DataFrame:
    """Read the whole landing zone as one frame, keeping the source file path."""
    files = raw_files(raw_root)
    if not files:
        empty = spark.createDataFrame([], EVENT_SCHEMA)
        return empty.withColumn("source_file", F.lit(None).cast("string"))
    # Pass explicit file paths instead of the parent directory: the ingest_date=
    # directories are an operational detail, and the event itself carries
    # ingested_at, so there is nothing to gain from partition discovery here.
    return spark.read.schema(EVENT_SCHEMA).json(files).withColumn("source_file", F.input_file_name())


def parse_timestamps(df: DataFrame) -> DataFrame:
    return df.withColumn("event_time_ts", F.to_timestamp("event_time", TIMESTAMP_FORMAT)).withColumn(
        "ingested_at_ts", F.to_timestamp("ingested_at", TIMESTAMP_FORMAT)
    )


def _quarantine_reason() -> F.Column:
    """One reason per bad row, first match wins, so the reason is deterministic."""
    return (
        F.when(F.col("event_id").isNull() | (F.trim("event_id") == ""), F.lit("missing_event_id"))
        .when(F.col("order_id").isNull() | (F.trim("order_id") == ""), F.lit("missing_order_id"))
        .when(F.col("event_time_ts").isNull(), F.lit("unparseable_event_time"))
        .when(F.col("ingested_at_ts").isNull(), F.lit("unparseable_ingested_at"))
        .when(~F.col("event_type").isin(*EVENT_TYPES), F.lit("unknown_event_type"))
        .otherwise(F.lit(None).cast("string"))
    )


def split_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Separate rows that cannot be interpreted from rows that can.

    Unparseable rows are kept in a quarantine zone with a reason rather than
    dropped, so a broken upstream release is visible instead of silent.
    """
    marked = df.withColumn("_quarantine_reason", _quarantine_reason())
    bad = marked.filter(F.col("_quarantine_reason").isNotNull())
    good = marked.filter(F.col("_quarantine_reason").isNull()).drop("_quarantine_reason")
    return good, bad


def dedupe_latest_per_order(df: DataFrame) -> DataFrame:
    """Collapse the event stream to one row per order.

    The feed is at-least-once, so the same event id can arrive twice and an
    order can be revised. Ordering by (event_time, ingested_at, event_id) makes
    the winner deterministic: newest business fact first, and when two copies
    tie, the one ingested last, and when even that ties, the larger event id.
    """
    window = Window.partitionBy("order_id").orderBy(
        F.col("event_time_ts").desc(), F.col("ingested_at_ts").desc(), F.col("event_id").desc()
    )
    return (
        df.withColumn("_rank", F.row_number().over(window))
        .filter(F.col("_rank") == 1)
        .drop("_rank")
    )


def enrich(df: DataFrame) -> DataFrame:
    """Project the serving contract: derived columns, stable names, no internals."""
    return df.select(
        F.col("order_id"),
        F.to_date("event_time_ts").alias("order_date"),
        F.col("status"),
        (F.col("status") == "cancelled").alias("is_cancelled"),
        F.col("customer_id"),
        F.col("store_id"),
        F.col("sku"),
        F.col("quantity"),
        F.col("unit_price_cents"),
        (F.col("quantity") * F.col("unit_price_cents")).alias("gross_amount_cents"),
        F.col("currency"),
        F.col("payment_method"),
        F.col("channel"),
        F.col("event_type").alias("last_event_type"),
        F.col("event_time_ts").alias("last_event_time"),
        F.col("ingested_at_ts").alias("last_ingested_at"),
        F.col("event_id"),
        F.col("source_file"),
    )


@dataclass
class TransformStats:
    """Counts that go into the manifest.

    ``events_superseded`` is a landing-zone-wide figure, not a per-date one: it
    counts events collapsed by dedupe across every date, so it is the same for
    each date in one run. That is deliberate - it measures how noisy the feed
    is, not how much work a single date did.
    """

    input_rows: int = 0
    quarantined_rows: int = 0
    events_superseded: int = 0
    partition_rows: int = 0
    quarantine_by_reason: dict = field(default_factory=dict)


def transform_for_date(spark: SparkSession, paths, dt: str, run_id: str) -> TransformStats:
    """Clean, dedupe and write one business date to the staging zone.

    Note what ``dt`` filters on: ``order_date``, derived from ``event_time``,
    never the ingest date. That single choice is what makes backfill and late
    data the same operation - rerunning a date picks up every event that has
    landed since, whenever it arrived.
    """
    raw = parse_timestamps(read_raw(spark, paths.raw))
    good, bad = split_quarantine(raw)

    stats = TransformStats()
    stats.input_rows = raw.count()

    if bad.limit(1).count() > 0:
        (
            bad.select(
                "event_id",
                "order_id",
                "event_type",
                "event_time",
                "ingested_at",
                "_quarantine_reason",
                "source_file",
            )
            .withColumn("quarantined_for_dt", F.lit(dt))
            .coalesce(1)
            .write.mode("overwrite")
            .parquet(str(paths.quarantine / f"dt={dt}"))
        )
        stats.quarantined_rows = bad.count()
        reasons = {
            row["_quarantine_reason"]: row["count"]
            for row in bad.groupBy("_quarantine_reason").count().collect()
        }
        stats.quarantine_by_reason = reasons

    deduped = dedupe_latest_per_order(good).cache()
    # Filter on the event date, derived from event_time, not on the ingest date.
    for_dt = deduped.filter(F.to_date("event_time_ts") == F.lit(dt).cast("date"))
    stats.partition_rows = for_dt.count()
    stats.events_superseded = good.count() - deduped.count()

    (
        enrich(for_dt)
        .repartition(1)
        .write.mode("overwrite")
        .parquet(str(paths.staging / f"dt={dt}"))
    )
    deduped.unpersist()
    return stats
