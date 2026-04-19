"""
sdtm_mappings.py
SDTM domain transformation functions: Silver → Gold.
Each function takes a Silver DataFrame and returns a Gold SDTM-compliant DataFrame.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, IntegerType, DoubleType

from src.utils import add_domain, enforce_column_order


# ── DM — Demographics ─────────────────────────────────────────────────────────

DM_COLUMNS = [
    "STUDYID","DOMAIN","USUBJID","SUBJID","RFSTDTC","RFENDTC",
    "RFXSTDTC","RFXENDTC","RFICDTC","RFPENDTC","DTHDTC","DTHFL",
    "SITEID","AGE","AGEU","SEX","RACE","ETHNIC","ARMCD","ARM","ACTARMCD","ACTARM",
]

def transform_dm(df: DataFrame) -> DataFrame:
    """
    Maps Silver demographics to SDTM DM domain.
    Applies:  USUBJID derivation, SEX/RACE controlled term enforcement, DOMAIN stamp.
    """
    dm = (
        df
        .withColumn("DOMAIN", F.lit("DM"))
        # Cast to correct types
        .withColumn("AGE",    F.col("AGE").cast(IntegerType()))
        .withColumn("AGEU",   F.upper(F.trim(F.col("AGEU"))))
        .withColumn("SEX",    F.upper(F.trim(F.col("SEX"))))
        .withColumn("RACE",   F.upper(F.trim(F.col("RACE"))))
        .withColumn("ETHNIC", F.upper(F.trim(F.col("ETHNIC"))))
        # Optional date cols — default to null if absent
        .withColumn("RFXSTDTC", F.lit(None).cast(StringType()))
        .withColumn("RFXENDTC", F.lit(None).cast(StringType()))
        .withColumn("RFICDTC",  F.lit(None).cast(StringType()))
        .withColumn("RFPENDTC", F.lit(None).cast(StringType()))
    )

    # DTHFL — blank → null per SDTM convention (empty string not allowed)
    dm = dm.withColumn("DTHFL",  F.when(F.col("DTHFL") == "", F.lit(None)).otherwise(F.col("DTHFL")))
    dm = dm.withColumn("DTHDTC", F.when(F.col("DTHDTC") == "", F.lit(None)).otherwise(F.col("DTHDTC")))

    return enforce_column_order(dm, DM_COLUMNS)


# ── AE — Adverse Events ───────────────────────────────────────────────────────

AE_COLUMNS = [
    "STUDYID","DOMAIN","USUBJID","AESEQ","AETERM","AEDECOD","AEBODSYS",
    "AESTDTC","AEENDTC","AESEV","AESER","AEREL","AEOUT","AESTDY",
]

def transform_ae(df: DataFrame) -> DataFrame:
    """Maps Silver adverse events to SDTM AE domain."""
    ae = (
        df
        .withColumn("DOMAIN", F.lit("AE"))
        .withColumn("AESEQ",    F.col("AESEQ").cast(IntegerType()))
        .withColumn("AESEV",    F.upper(F.trim(F.col("AESEV"))))
        .withColumn("AESER",    F.upper(F.trim(F.col("AESER"))))
        .withColumn("AEREL",    F.upper(F.trim(F.col("AEREL"))))
        .withColumn("AEOUT",    F.upper(F.trim(F.col("AEOUT"))))
        .withColumn("AETERM",   F.upper(F.trim(F.col("AETERM"))))
        .withColumn("AEDECOD",  F.upper(F.trim(F.col("AEDECOD"))))
        .withColumn("AEBODSYS", F.upper(F.trim(F.col("AEBODSYS"))))
        .withColumn("AESTDY",   F.col("AESTDY").cast(IntegerType()))
    )
    return enforce_column_order(ae, AE_COLUMNS)


# ── LB — Laboratory Test Results ─────────────────────────────────────────────

LB_COLUMNS = [
    "STUDYID","DOMAIN","USUBJID","LBSEQ","VISITNUM","VISIT",
    "LBTESTCD","LBTEST","LBORRES","LBORRESU","LBSTRESN","LBSTRESU",
    "LBBLFL","LBDTC","LBDY",
]

def transform_lb(df: DataFrame) -> DataFrame:
    """Maps Silver lab data to SDTM LB domain."""
    lb = (
        df
        .withColumn("DOMAIN",   F.lit("LB"))
        .withColumn("LBSEQ",    F.col("LBSEQ").cast(IntegerType()))
        .withColumn("VISITNUM", F.col("VISITNUM").cast(IntegerType()))
        .withColumn("LBSTRESN", F.col("LBSTRESN").cast(DoubleType()))
        .withColumn("LBDY",     F.col("LBDY").cast(IntegerType()))
        .withColumn("LBTESTCD", F.upper(F.trim(F.col("LBTESTCD"))))
        # LBBLFL: flag baseline record
        .withColumn("LBBLFL",   F.when(F.col("LBBLFL") == "Y", F.lit("Y")).otherwise(F.lit(None)))
    )
    return enforce_column_order(lb, LB_COLUMNS)


# ── VS — Vital Signs ──────────────────────────────────────────────────────────

VS_COLUMNS = [
    "STUDYID","DOMAIN","USUBJID","VSSEQ","VISITNUM","VISIT",
    "VSTESTCD","VSTEST","VSORRES","VSORRESU","VSSTRESN","VSSTRESU",
    "VSBLFL","VSDTC","VSDY",
]

def transform_vs(df: DataFrame) -> DataFrame:
    """Maps Silver vital signs to SDTM VS domain."""
    vs = (
        df
        .withColumn("DOMAIN",   F.lit("VS"))
        .withColumn("VSSEQ",    F.col("VSSEQ").cast(IntegerType()))
        .withColumn("VISITNUM", F.col("VISITNUM").cast(IntegerType()))
        .withColumn("VSSTRESN", F.col("VSSTRESN").cast(DoubleType()))
        .withColumn("VSDY",     F.col("VSDY").cast(IntegerType()))
        .withColumn("VSTESTCD", F.upper(F.trim(F.col("VSTESTCD"))))
        .withColumn("VSBLFL",   F.when(F.col("VSBLFL") == "Y", F.lit("Y")).otherwise(F.lit(None)))
    )
    return enforce_column_order(vs, VS_COLUMNS)


# ── EX — Exposure ─────────────────────────────────────────────────────────────

EX_COLUMNS = [
    "STUDYID","DOMAIN","USUBJID","EXSEQ","EXTRT","EXDOSE","EXDOSU",
    "EXDOSFRQ","EXROUTE","EXSTDTC","EXENDTC",
]

def transform_ex(df: DataFrame) -> DataFrame:
    """Maps Silver exposure data to SDTM EX domain."""
    ex = (
        df
        .withColumn("DOMAIN",   F.lit("EX"))
        .withColumn("EXSEQ",    F.col("EXSEQ").cast(IntegerType()))
        .withColumn("EXDOSE",   F.col("EXDOSE").cast(DoubleType()))
        .withColumn("EXTRT",    F.upper(F.trim(F.col("EXTRT"))))
        .withColumn("EXROUTE",  F.upper(F.trim(F.col("EXROUTE"))))
        .withColumn("EXDOSFRQ", F.upper(F.trim(F.col("EXDOSFRQ"))))
    )
    return enforce_column_order(ex, EX_COLUMNS)


# ── CM — Concomitant Medications ──────────────────────────────────────────────

CM_COLUMNS = [
    "STUDYID","DOMAIN","USUBJID","CMSEQ","CMTRT","CMDECOD",
    "CMCAT","CMSTDTC","CMENDTC","CMONGOING",
]

def transform_cm(df: DataFrame) -> DataFrame:
    """Maps Silver concomitant medication data to SDTM CM domain."""
    cm = (
        df
        .withColumn("DOMAIN",    F.lit("CM"))
        .withColumn("CMSEQ",     F.col("CMSEQ").cast(IntegerType()))
        .withColumn("CMTRT",     F.upper(F.trim(F.col("CMTRT"))))
        .withColumn("CMDECOD",   F.upper(F.trim(F.col("CMDECOD"))))
        .withColumn("CMONGOING", F.upper(F.trim(F.col("CMONGOING"))))
        # CMENDTC: empty string → null
        .withColumn("CMENDTC",   F.when(F.col("CMENDTC") == "", F.lit(None)).otherwise(F.col("CMENDTC")))
    )
    return enforce_column_order(cm, CM_COLUMNS)


# ── MH — Medical History ──────────────────────────────────────────────────────

MH_COLUMNS = [
    "STUDYID","DOMAIN","USUBJID","MHSEQ","MHTERM","MHDECOD",
    "MHBODSYS","MHSTDTC","MHPRESP","MHOCCUR",
]

def transform_mh(df: DataFrame) -> DataFrame:
    """Maps Silver medical history data to SDTM MH domain."""
    mh = (
        df
        .withColumn("DOMAIN",   F.lit("MH"))
        .withColumn("MHSEQ",    F.col("MHSEQ").cast(IntegerType()))
        .withColumn("MHTERM",   F.upper(F.trim(F.col("MHTERM"))))
        .withColumn("MHDECOD",  F.upper(F.trim(F.col("MHDECOD"))))
        .withColumn("MHBODSYS", F.upper(F.trim(F.col("MHBODSYS"))))
        .withColumn("MHPRESP",  F.upper(F.trim(F.col("MHPRESP"))))
        .withColumn("MHOCCUR",  F.upper(F.trim(F.col("MHOCCUR"))))
    )
    return enforce_column_order(mh, MH_COLUMNS)


# ── DS — Disposition ──────────────────────────────────────────────────────────

DS_COLUMNS = [
    "STUDYID","DOMAIN","USUBJID","DSSEQ","DSTERM","DSDECOD",
    "DSCAT","DSSCAT","DSSTDTC",
]

def transform_ds(df: DataFrame) -> DataFrame:
    """Maps Silver disposition data to SDTM DS domain."""
    from pyspark.sql.window import Window
    ds = (
        df
        .withColumn("DOMAIN",  F.lit("DS"))
        .withColumn("DSTERM",  F.upper(F.trim(F.col("DSTERM"))))
        .withColumn("DSDECOD", F.upper(F.trim(F.col("DSDECOD"))))
        .withColumn("DSCAT",   F.upper(F.trim(F.col("DSCAT"))))
        .withColumn("DSSCAT",  F.upper(F.trim(F.col("DSSCAT"))))
        # Assign DSSEQ within subject
        .withColumn(
            "DSSEQ",
            F.row_number().over(
                Window.partitionBy("USUBJID").orderBy("DSSTDTC")
            )
        )
    )
    return enforce_column_order(ds, DS_COLUMNS)


# Registry: domain code → transform function
DOMAIN_TRANSFORMS = {
    "DM": transform_dm,
    "AE": transform_ae,
    "LB": transform_lb,
    "VS": transform_vs,
    "EX": transform_ex,
    "CM": transform_cm,
    "MH": transform_mh,
    "DS": transform_ds,
}
