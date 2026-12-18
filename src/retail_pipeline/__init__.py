"""Batch pipeline for synthetic retail order events.

A small, runnable reference implementation: raw JSONL landing zone -> PySpark
transform with dedupe and enrichment -> validation gate -> partitioned Parquet
warehouse. See README.md for the design decisions behind each step.
"""

__version__ = "0.1.0"
