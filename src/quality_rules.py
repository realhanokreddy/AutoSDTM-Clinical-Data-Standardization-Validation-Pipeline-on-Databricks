"""
quality_rules.py
SDTM conformance checks — mimics Pinnacle 21 / OpenCDISC rule engine.
Returns a summary DataFrame of findings for each domain.
"""

import re
import json
import os
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType

CONFIG_PATH = os.path.join(os.path.dirname(__file__), "..", "config", "domain_specs.json")


def _load_config():
    with open(CONFIG_PATH) as f:
        return json.load(f)


def _finding(domain: str, rule_id: str, severity: str, message: str, count: int) -> dict:
    return {
        "domain":       domain,
        "rule_id":      rule_id,
        "severity":     severity,
        "message":      message,
        "record_count": count,
    }


FINDINGS_SCHEMA = StructType([
    StructField("domain",       StringType(), False),
    StructField("rule_id",      StringType(), False),
    StructField("severity",     StringType(), False),
    StructField("message",      StringType(), False),
    StructField("record_count", LongType(),   False),
])

ISO8601_RE = r"^\d{4}(-\d{2}(-\d{2}(T\d{2}:\d{2}(:\d{2})?)?)?)?$"


# ── Individual rule checks ────────────────────────────────────────────────────

def check_required_variables(df: DataFrame, domain: str, config: dict) -> list:
    """SD001 — Required variables must be present in the domain dataset."""
    findings = []
    required = config["domains"][domain]["required_variables"]
    missing = [v for v in required if v not in df.columns]
    for var in missing:
        findings.append(_finding(domain, "SD001", "ERROR",
                                 f"Required variable '{var}' is missing from {domain}", 0))
    return findings


def check_controlled_terminology(df: DataFrame, domain: str, config: dict) -> list:
    """SD002 — Variable values must belong to allowed CDISC controlled terms."""
    findings = []
    ct_map = config["domains"][domain].get("controlled_terms", {})
    for var, allowed in ct_map.items():
        if var not in df.columns:
            continue
        bad_count = (
            df
            .filter(F.col(var).isNotNull() & ~F.col(var).isin(allowed))
            .count()
        )
        if bad_count > 0:
            findings.append(_finding(domain, "SD002", "ERROR",
                                     f"{domain}.{var} has {bad_count} values not in CDISC CT: {allowed}",
                                     bad_count))
    return findings


def check_duplicate_keys(df: DataFrame, domain: str, config: dict) -> list:
    """SD003 — Key variable combination must be unique per SDTM IG."""
    findings = []
    keys = config["domains"][domain]["key_variables"]
    valid_keys = [k for k in keys if k in df.columns]
    if not valid_keys:
        return findings
    dupes = (
        df
        .groupBy(*valid_keys)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )
    if dupes > 0:
        findings.append(_finding(domain, "SD003", "ERROR",
                                 f"{domain}: {dupes} duplicate key combinations found ({valid_keys})",
                                 dupes))
    return findings


def check_date_format(df: DataFrame, domain: str) -> list:
    """SD004 — Date fields must conform to ISO 8601 partial-date format."""
    findings = []
    date_cols = [c for c in df.columns if c.endswith("DTC")]
    for col in date_cols:
        bad_count = (
            df
            .filter(
                F.col(col).isNotNull() &
                (F.col(col) != "") &
                ~F.col(col).rlike(ISO8601_RE)
            )
            .count()
        )
        if bad_count > 0:
            findings.append(_finding(domain, "SD004", "ERROR",
                                     f"{domain}.{col} has {bad_count} non-ISO8601 values",
                                     bad_count))
    return findings


def check_usubjid_integrity(df: DataFrame, domain: str, dm_df: DataFrame) -> list:
    """SD005 — Every USUBJID in a domain must exist in DM."""
    findings = []
    if "USUBJID" not in df.columns:
        return findings
    dm_usubjids = dm_df.select("USUBJID").distinct()
    orphans = (
        df
        .select("USUBJID")
        .distinct()
        .join(dm_usubjids, on="USUBJID", how="left_anti")
        .count()
    )
    if orphans > 0:
        findings.append(_finding(domain, "SD005", "ERROR",
                                 f"{domain}: {orphans} USUBJID(s) not found in DM",
                                 orphans))
    return findings


def check_date_sequence(df: DataFrame, domain: str, start_col: str, end_col: str) -> list:
    """SD006 — End date must not precede start date."""
    findings = []
    if start_col not in df.columns or end_col not in df.columns:
        return findings
    bad_count = (
        df
        .filter(
            F.col(start_col).isNotNull() &
            F.col(end_col).isNotNull() &
            (F.col(end_col) != "") &
            (F.to_date(F.col(end_col), "yyyy-MM-dd") < F.to_date(F.col(start_col), "yyyy-MM-dd"))
        )
        .count()
    )
    if bad_count > 0:
        findings.append(_finding(domain, "SD006", "WARNING",
                                 f"{domain}: {bad_count} records where {end_col} < {start_col}",
                                 bad_count))
    return findings


def check_ae_dates_within_study(ae_df: DataFrame, dm_df: DataFrame) -> list:
    """SD007 — AE start date must be on or after the subject's reference start date (RFSTDTC)."""
    findings = []
    ae_with_dm = ae_df.join(
        dm_df.select("USUBJID", "RFSTDTC"),
        on="USUBJID", how="left"
    )
    bad_count = (
        ae_with_dm
        .filter(
            F.col("AESTDTC").isNotNull() & F.col("RFSTDTC").isNotNull() &
            (F.to_date("AESTDTC", "yyyy-MM-dd") < F.to_date("RFSTDTC", "yyyy-MM-dd"))
        )
        .count()
    )
    if bad_count > 0:
        findings.append(_finding("AE", "SD007", "WARNING",
                                 f"AE: {bad_count} records where AESTDTC < DM.RFSTDTC",
                                 bad_count))
    return findings


# ── Master quality check runner ───────────────────────────────────────────────

def run_quality_checks(
    spark: SparkSession,
    domain_dfs: dict,          # e.g. {"DM": dm_df, "AE": ae_df, ...}
    date_seq_rules: dict = None,  # e.g. {"AE": ("AESTDTC","AEENDTC"), "EX": ("EXSTDTC","EXENDTC")}
) -> DataFrame:
    """
    Runs all conformance rules across all domains and returns a findings DataFrame.

    Parameters
    ----------
    spark         : active SparkSession
    domain_dfs    : dict mapping domain code → Gold DataFrame
    date_seq_rules: dict mapping domain → (start_col, end_col) for SD006 checks

    Returns
    -------
    DataFrame with schema [domain, rule_id, severity, message, record_count]
    """
    config = _load_config()
    date_seq_rules = date_seq_rules or {
        "AE": ("AESTDTC", "AEENDTC"),
        "EX": ("EXSTDTC", "EXENDTC"),
        "CM": ("CMSTDTC", "CMENDTC"),
    }

    all_findings = []
    dm_df = domain_dfs.get("DM")

    for domain, df in domain_dfs.items():
        if domain not in config["domains"]:
            continue

        all_findings += check_required_variables(df, domain, config)
        all_findings += check_controlled_terminology(df, domain, config)
        all_findings += check_duplicate_keys(df, domain, config)
        all_findings += check_date_format(df, domain)

        if dm_df is not None and domain != "DM":
            all_findings += check_usubjid_integrity(df, domain, dm_df)

        if domain in date_seq_rules:
            start_col, end_col = date_seq_rules[domain]
            all_findings += check_date_sequence(df, domain, start_col, end_col)

    # Cross-domain: AE dates vs study period
    if "AE" in domain_dfs and dm_df is not None:
        all_findings += check_ae_dates_within_study(domain_dfs["AE"], dm_df)

    # Build results DataFrame
    if not all_findings:
        all_findings = [_finding("ALL", "INFO", "INFO", "No conformance issues found.", 0)]

    return spark.createDataFrame(all_findings, schema=FINDINGS_SCHEMA)
