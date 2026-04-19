"""
utils.py
Shared PySpark utility functions used across all pipeline notebooks.
"""

import re
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


# ── USUBJID ───────────────────────────────────────────────────────────────────

def build_usubjid(df: DataFrame,
                  studyid_col: str = "STUDYID",
                  siteid_col:  str = "SITEID",
                  subjid_col:  str = "SUBJID") -> DataFrame:
    """
    Derives USUBJID as STUDYID-SITEID-SUBJID per SDTM IG.
    Overwrites any existing USUBJID column to guarantee consistency.
    """
    return df.withColumn(
        "USUBJID",
        F.concat_ws("-", F.col(studyid_col), F.col(siteid_col), F.col(subjid_col))
    )


# ── Date helpers ──────────────────────────────────────────────────────────────

ISO8601_RE = r"^\d{4}(-\d{2}(-\d{2}(T\d{2}:\d{2}(:\d{2})?)?)?)?$"

def validate_iso8601(date_col: str) -> "Column":
    """
    Returns a boolean Column that is True when the value matches
    ISO 8601 partial-date format used by SDTM (YYYY / YYYY-MM / YYYY-MM-DD).
    """
    return (
        F.col(date_col).isNull() |
        F.regexp_extract(F.col(date_col), ISO8601_RE, 0).cast(StringType()).isNotNull()
    ) & (F.regexp_extract(F.col(date_col), ISO8601_RE, 0) != "")


def coerce_date(date_col: str) -> "Column":
    """
    Attempts to parse a raw date string into YYYY-MM-DD.
    Handles common formats: YYYY-MM-DD, MM/DD/YYYY, DD-MON-YYYY.
    Returns null for unparseable values — downstream quality checks flag these.
    """
    return F.coalesce(
        F.to_date(F.col(date_col), "yyyy-MM-dd"),
        F.to_date(F.col(date_col), "MM/dd/yyyy"),
        F.to_date(F.col(date_col), "dd-MMM-yyyy"),
    )


# ── DOMAIN column ─────────────────────────────────────────────────────────────

def add_domain(df: DataFrame, domain: str) -> DataFrame:
    """Adds the DOMAIN variable (required in all SDTM datasets)."""
    return df.withColumn("DOMAIN", F.lit(domain))


# ── SEQ number ────────────────────────────────────────────────────────────────

def assign_seq(df: DataFrame,
               seq_col: str,
               partition_col: str = "USUBJID",
               order_cols: list = None) -> DataFrame:
    """
    Generates a sequential integer sequence number within each subject,
    ordered by the provided order_cols (or existing seq_col if numeric).
    """
    from pyspark.sql.window import Window
    order_cols = order_cols or [seq_col]
    w = Window.partitionBy(partition_col).orderBy(*[F.col(c) for c in order_cols])
    return df.withColumn(seq_col, F.row_number().over(w))


# ── Metadata ──────────────────────────────────────────────────────────────────

def add_pipeline_metadata(df: DataFrame,
                           source_file: str,
                           batch_id: str = None) -> DataFrame:
    """Stamps ingestion metadata on Bronze rows."""
    return (
        df
        .withColumn("_source_file",          F.lit(source_file))
        .withColumn("_ingestion_timestamp",   F.current_timestamp())
        .withColumn("_batch_id",              F.lit(batch_id or "BATCH_001"))
    )


# ── Delta helpers ─────────────────────────────────────────────────────────────

def write_delta(df: DataFrame,
                path: str,
                mode: str = "overwrite",
                partition_by: list = None) -> None:
    """
    Writes a DataFrame to Delta Lake.
    mode: 'overwrite' (full refresh) | 'append' | 'merge' handled externally.
    """
    writer = df.write.format("delta").mode(mode)
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(path)


def read_delta(spark: SparkSession, path: str) -> DataFrame:
    """Reads a Delta table from the given path."""
    return spark.read.format("delta").load(path)


# ── Schema enforcement ────────────────────────────────────────────────────────

def enforce_column_order(df: DataFrame, columns: list) -> DataFrame:
    """
    Selects only the specified columns in order.
    Adds null columns for any that are missing (non-fatal for optional vars).
    """
    for col in columns:
        if col not in df.columns:
            df = df.withColumn(col, F.lit(None).cast(StringType()))
    return df.select(*columns)
