"""
test_transformations.py
Basic unit tests for SDTM domain transformation functions.
Run with: pytest tests/
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

import sys, os
sys.path.insert(0, os.path.abspath(".."))

from src.sdtm_mappings import transform_dm, transform_ae, transform_lb, transform_ex, transform_ds
from src.utils import build_usubjid, enforce_column_order


@pytest.fixture(scope="session")
def spark():
    return (
        SparkSession.builder
        .master("local[1]")
        .appName("SDTM_Tests")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )


# ── DM ────────────────────────────────────────────────────────────────────────

def test_dm_required_columns(spark):
    data = [{
        "STUDYID":"CDISCPILOT01","SITEID":"001","SUBJID":"0001",
        "USUBJID":"CDISCPILOT01-001-0001","AGE":65,"AGEU":"YEARS",
        "SEX":"m","RACE":"white","ETHNIC":"not hispanic or latino",
        "ARMCD":"A","ARM":"Placebo","ACTARMCD":"A","ACTARM":"Placebo",
        "RFSTDTC":"2013-01-14","RFENDTC":"2013-07-14","DTHFL":"","DTHDTC":"",
    }]
    df = spark.createDataFrame(data)
    result = transform_dm(df)
    assert "DOMAIN" in result.columns
    assert result.select("DOMAIN").first()[0] == "DM"

def test_dm_sex_uppercased(spark):
    data = [{"STUDYID":"S","SITEID":"001","SUBJID":"0001","USUBJID":"S-001-0001",
              "AGE":70,"AGEU":"YEARS","SEX":"f","RACE":"WHITE","ETHNIC":"NOT HISPANIC OR LATINO",
              "ARMCD":"A","ARM":"Placebo","ACTARMCD":"A","ACTARM":"Placebo",
              "RFSTDTC":"2013-01-14","RFENDTC":"2013-07-14","DTHFL":"","DTHDTC":""}]
    df = spark.createDataFrame(data)
    result = transform_dm(df)
    assert result.select("SEX").first()[0] == "F"

def test_dm_dthfl_blank_to_null(spark):
    data = [{"STUDYID":"S","SITEID":"001","SUBJID":"0001","USUBJID":"S-001-0001",
              "AGE":70,"AGEU":"YEARS","SEX":"M","RACE":"WHITE","ETHNIC":"NOT HISPANIC OR LATINO",
              "ARMCD":"A","ARM":"Placebo","ACTARMCD":"A","ACTARM":"Placebo",
              "RFSTDTC":"2013-01-14","RFENDTC":"2013-07-14","DTHFL":"","DTHDTC":""}]
    df = spark.createDataFrame(data)
    result = transform_dm(df)
    assert result.select("DTHFL").first()[0] is None


# ── AE ────────────────────────────────────────────────────────────────────────

def test_ae_domain_value(spark):
    data = [{"STUDYID":"S","USUBJID":"S-001-0001","AESEQ":1,"AETERM":"HEADACHE",
              "AEDECOD":"HEADACHE","AEBODSYS":"Nervous system disorders",
              "AESTDTC":"2013-02-01","AEENDTC":"2013-02-05",
              "AESEV":"mild","AESER":"N","AEREL":"RELATED","AEOUT":"RECOVERED/RESOLVED","AESTDY":18}]
    df = spark.createDataFrame(data)
    result = transform_ae(df)
    assert result.select("DOMAIN").first()[0] == "AE"
    assert result.select("AESEV").first()[0] == "MILD"

def test_ae_aeseq_is_integer(spark):
    data = [{"STUDYID":"S","USUBJID":"S-001-0001","AESEQ":"2","AETERM":"NAUSEA",
              "AEDECOD":"NAUSEA","AEBODSYS":"Gastrointestinal disorders",
              "AESTDTC":"2013-03-01","AEENDTC":"2013-03-03",
              "AESEV":"MILD","AESER":"N","AEREL":"NOT RELATED","AEOUT":"RECOVERED/RESOLVED","AESTDY":45}]
    df = spark.createDataFrame(data)
    result = transform_ae(df)
    seq_val = result.select("AESEQ").first()[0]
    assert isinstance(seq_val, int)


# ── LB ────────────────────────────────────────────────────────────────────────

def test_lb_baseline_flag(spark):
    data = [
        {"STUDYID":"S","USUBJID":"S-001-0001","LBSEQ":1,"VISITNUM":2,"VISIT":"BASELINE",
         "LBTESTCD":"ALT","LBTEST":"Alanine Aminotransferase","LBORRES":"25","LBORRESU":"U/L",
         "LBSTRESN":25.0,"LBSTRESU":"U/L","LBBLFL":"Y","LBDTC":"2013-01-14","LBDY":1},
        {"STUDYID":"S","USUBJID":"S-001-0001","LBSEQ":2,"VISITNUM":3,"VISIT":"WEEK 2",
         "LBTESTCD":"ALT","LBTEST":"Alanine Aminotransferase","LBORRES":"28","LBORRESU":"U/L",
         "LBSTRESN":28.0,"LBSTRESU":"U/L","LBBLFL":"","LBDTC":"2013-01-28","LBDY":15},
    ]
    df = spark.createDataFrame(data)
    result = transform_lb(df)
    flags = [r["LBBLFL"] for r in result.collect()]
    assert "Y" in flags
    assert None in flags   # blank converted to null


# ── EX ────────────────────────────────────────────────────────────────────────

def test_ex_dose_is_double(spark):
    data = [{"STUDYID":"S","USUBJID":"S-001-0001","EXSEQ":1,"EXTRT":"Xanomeline Low Dose",
              "EXDOSE":"54","EXDOSU":"mg","EXDOSFRQ":"QD","EXROUTE":"TRANSDERMAL",
              "EXSTDTC":"2013-01-14","EXENDTC":"2013-07-14"}]
    df = spark.createDataFrame(data)
    result = transform_ex(df)
    dose = result.select("EXDOSE").first()[0]
    assert isinstance(dose, float)
    assert dose == 54.0


# ── DS ────────────────────────────────────────────────────────────────────────

def test_ds_seq_assigned(spark):
    data = [
        {"STUDYID":"S","USUBJID":"S-001-0001","DSTERM":"COMPLETED","DSDECOD":"COMPLETED",
         "DSCAT":"DISPOSITION EVENT","DSSCAT":"STUDY COMPLETION","DSSTDTC":"2013-07-14"},
        {"STUDYID":"S","USUBJID":"S-001-0001","DSTERM":"ADVERSE EVENT","DSDECOD":"ADVERSE EVENT",
         "DSCAT":"DISPOSITION EVENT","DSSCAT":"STUDY DISCONTINUATION","DSSTDTC":"2013-04-01"},
    ]
    df = spark.createDataFrame(data)
    result = transform_ds(df)
    seqs = sorted([r["DSSEQ"] for r in result.collect()])
    assert seqs == [1, 2]


# ── Utils ─────────────────────────────────────────────────────────────────────

def test_build_usubjid(spark):
    data = [{"STUDYID":"CDISCPILOT01","SITEID":"001","SUBJID":"0001","USUBJID":"old"}]
    df = spark.createDataFrame(data)
    result = build_usubjid(df)
    assert result.select("USUBJID").first()[0] == "CDISCPILOT01-001-0001"

def test_enforce_column_order_adds_missing(spark):
    data = [{"A":"1","B":"2"}]
    df = spark.createDataFrame(data)
    result = enforce_column_order(df, ["A","B","C"])
    assert "C" in result.columns
    assert result.select("C").first()[0] is None
