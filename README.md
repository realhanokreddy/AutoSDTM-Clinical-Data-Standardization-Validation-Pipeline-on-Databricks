# Clinical Data SDTM Pipeline
### PySpark · Databricks · Delta Lake · CDISC Standards

An end-to-end clinical data engineering pipeline that ingests raw clinical trial data, transforms it into **8 SDTM-compliant domains** following **CDISC SDTM IG 3.4** standards, validates conformance, and produces clinical analysis summaries — built with PySpark on Databricks using a **medallion architecture** (Bronze → Silver → Gold).

---

## Table of Contents
1. [Project Overview](#1-project-overview)
2. [Architecture](#2-architecture)
3. [Project Structure](#3-project-structure)
4. [SDTM Domains Implemented](#4-sdtm-domains-implemented)
5. [Pipeline Notebooks](#5-pipeline-notebooks)
6. [Data](#6-data)
7. [How to Run — Local](#7-how-to-run--local)
8. [How to Run — Databricks](#8-how-to-run--databricks)
9. [Quality / Conformance Rules](#9-quality--conformance-rules)
10. [Clinical Analysis Outputs](#10-clinical-analysis-outputs)
11. [Tech Stack](#11-tech-stack)
12. [Resume Bullet Points](#12-resume-bullet-points)

---

## 1. Project Overview

This project simulates a real-world clinical data engineering workflow used in pharmaceutical clinical trials. The pipeline:

- Ingests raw clinical trial CSVs (modelled on **CDISCPILOT01** — the CDISC public pilot study)
- Applies a **Bronze → Silver → Gold medallion architecture** using **Delta Lake**
- Transforms cleansed data into **8 SDTM domains** with correct variable names, data types, and controlled terminology per CDISC standards
- Runs **automated SDTM conformance checks** (mimicking Pinnacle 21 / OpenCDISC)
- Produces standard clinical summary tables (disposition, AE frequency, lab shifts, vitals trends)

**Study Context:** CDISCPILOT01 is a double-blind, parallel-group study comparing Xanomeline (Low Dose & High Dose) vs Placebo in 254 subjects with Alzheimer's disease.

---

## 2. Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                        DATABRICKS WORKSPACE                          │
│                                                                       │
│  ┌──────────┐    ┌──────────┐    ┌──────────┐    ┌──────────────┐  │
│  │  RAW CSV │───▶│  BRONZE  │───▶│  SILVER  │───▶│     GOLD     │  │
│  │  Files   │    │  Delta   │    │  Delta   │    │  Delta SDTM  │  │
│  └──────────┘    └──────────┘    └──────────┘    └──────┬───────┘  │
│                                                          │           │
│                       ┌──────────────────────────────────▼──────┐  │
│                       │         QUALITY CHECKS (SD001-SD007)     │  │
│                       │   • Required variables   • CT compliance  │  │
│                       │   • Duplicate keys       • ISO 8601 dates │  │
│                       │   • USUBJID integrity    • Cross-domain   │  │
│                       └──────────────────────────────────┬──────┘  │
│                                                          │           │
│                       ┌──────────────────────────────────▼──────┐  │
│                       │         CLINICAL ANALYSIS SUMMARIES      │  │
│                       │  Table 14.1 Disposition  Table 14.2 Demo  │  │
│                       │  Table 16.2 AE Frequency Table 16.4 Labs  │  │
│                       └─────────────────────────────────────────┘  │
└─────────────────────────────────────────────────────────────────────┘
```

### Medallion Layer Details

| Layer | Format | Purpose | Schema |
|-------|--------|---------|--------|
| **Bronze** | Delta Lake | Raw ingestion — source-faithful, no transformations | As-is + metadata cols |
| **Silver** | Delta Lake | Cleansed — ISO 8601 dates, trimmed/upper strings, nulls, dedup | Standardized raw |
| **Gold** | Delta Lake | SDTM-compliant domain datasets per CDISC IG 3.4 | SDTM variable names & types |
| **Quality** | Delta Lake | Conformance findings report | domain, rule_id, severity, message, count |

---

## 3. Project Structure

```
pyspark_pro/
│
├── notebooks/                        ← Pipeline notebooks (run in order)
│   ├── 01_ingestion.py               ← Raw CSV → Bronze Delta
│   ├── 02_bronze_to_silver.py        ← Bronze → Silver (cleansing)
│   ├── 03_silver_to_gold_sdtm.py     ← Silver → Gold SDTM domains
│   ├── 04_quality_checks.py          ← SDTM conformance validation
│   └── 05_analysis_summary.py        ← Clinical analysis tables
│
├── src/                              ← Python source modules
│   ├── sdtm_mappings.py              ← Domain transformation functions (DM/AE/LB/VS/EX/CM/MH/DS)
│   ├── quality_rules.py              ← Conformance rule engine (SD001–SD007)
│   ├── controlled_terms.py           ← CDISC Controlled Terminology sets
│   └── utils.py                      ← Shared PySpark utilities (USUBJID, Delta I/O, etc.)
│
├── config/
│   └── domain_specs.json             ← SDTM domain metadata (required vars, CT, key vars)
│
├── data/
│   ├── raw/                          ← Source CSV files (generated or uploaded)
│   │   ├── dm.csv                    ← Demographics (254 subjects)
│   │   ├── ae.csv                    ← Adverse Events (~1,000 records)
│   │   ├── lb.csv                    ← Lab Results (~12,700 records)
│   │   ├── vs.csv                    ← Vital Signs (~9,500 records)
│   │   ├── ex.csv                    ← Exposure (254 records)
│   │   ├── cm.csv                    ← Concomitant Medications (~630 records)
│   │   ├── mh.csv                    ← Medical History (~490 records)
│   │   └── ds.csv                    ← Disposition (254 records)
│   ├── delta/                        ← Delta Lake tables (auto-created during pipeline run)
│   │   ├── bronze/
│   │   ├── silver/
│   │   └── gold/sdtm/
│   └── generate_synthetic_data.py    ← Synthetic CDISCPILOT01-style data generator
│
└── tests/
    └── test_transformations.py       ← pytest unit tests for SDTM transforms
```

---

## 4. SDTM Domains Implemented

All 8 domains follow **CDISC SDTM IG 3.4** variable specifications.

| Domain | Class | Description | Key Variables | Records |
|--------|-------|-------------|---------------|---------|
| **DM** | Special Purpose | Demographics — one record per subject | USUBJID, AGE, SEX, RACE, ARM, RFSTDTC | 254 |
| **AE** | Events | Adverse events during study | USUBJID, AESEQ, AETERM, AEDECOD, AEBODSYS, AESEV, AESER, AEREL | ~1,000 |
| **LB** | Findings | Lab test results per visit | USUBJID, LBSEQ, VISITNUM, LBTESTCD, LBORRES, LBSTRESN, LBBLFL | ~12,700 |
| **VS** | Findings | Vital signs per visit | USUBJID, VSSEQ, VISITNUM, VSTESTCD, VSORRES, VSSTRESN, VSBLFL | ~9,500 |
| **EX** | Interventions | Drug exposure records | USUBJID, EXSEQ, EXTRT, EXDOSE, EXROUTE, EXSTDTC, EXENDTC | 254 |
| **CM** | Interventions | Prior/concomitant medications | USUBJID, CMSEQ, CMTRT, CMDECOD, CMCAT, CMONGOING | ~630 |
| **MH** | Events | Medical history | USUBJID, MHSEQ, MHTERM, MHDECOD, MHBODSYS, MHOCCUR | ~490 |
| **DS** | Events | Disposition (completion/discontinuation) | USUBJID, DSSEQ, DSTERM, DSDECOD, DSCAT | 254 |

### USUBJID Derivation
```
USUBJID = STUDYID + "-" + SITEID + "-" + SUBJID
Example: CDISCPILOT01-001-0001
```
USUBJID is consistent across all domains and serves as the universal subject identifier.

---

## 5. Pipeline Notebooks

### 01 — Bronze Ingestion (`notebooks/01_ingestion.py`)
- Reads 8 raw CSVs using PySpark with `inferSchema`
- Adds ingestion metadata: `_source_file`, `_ingestion_timestamp`, `_batch_id`
- Writes each domain as a Delta table to `delta/bronze/{domain}/`
- Demonstrates Delta **time-travel** with `DESCRIBE HISTORY`

### 02 — Bronze → Silver (`notebooks/02_bronze_to_silver.py`)
- **Date standardization** — all date columns coerced to ISO 8601 (`YYYY-MM-DD`)
  - Handles formats: `YYYY-MM-DD`, `MM/DD/YYYY`, `DD-MON-YYYY`
- **String normalization** — trim + upper-case all categorical variables
- **Null handling** — empty strings (`""`) converted to `null` per SDTM spec
- **Deduplication** — exact duplicate rows dropped
- **Type casting** — numerics cast to correct types (DoubleType, IntegerType)

### 03 — Silver → Gold SDTM (`notebooks/03_silver_to_gold_sdtm.py`)
- Applies domain-specific transformation functions from `src/sdtm_mappings.py`
- Each domain:
  - Gets `DOMAIN` variable stamped (e.g., `"AE"`)
  - Has columns reordered to SDTM IG variable order
  - Has missing optional columns added as `null`
  - Has sequence numbers (`AESEQ`, `LBSEQ`, etc.) cast to integers
- Writes all 8 Gold Delta tables to `delta/gold/sdtm/{domain}/`

### 04 — Quality Checks (`notebooks/04_quality_checks.py`)
- Runs 7 conformance rule categories (see [Section 9](#9-quality--conformance-rules))
- Produces a findings DataFrame with: `domain`, `rule_id`, `severity`, `message`, `record_count`
- Writes findings to `delta/gold/quality_report/`
- Prints a pass/fail conformance verdict

### 05 — Analysis Summaries (`notebooks/05_analysis_summary.py`)
- Produces 6 standard clinical trial summary tables (see [Section 10](#10-clinical-analysis-outputs))
- Joins Gold SDTM domains together using `USUBJID`

---

## 6. Data

### Synthetic CDISCPILOT01 Data
The synthetic data generator (`data/generate_synthetic_data.py`) creates realistic clinical trial data modelled on the CDISC CDISCPILOT01 pilot study:

- **254 subjects** across 5 sites, 3 treatment arms (Placebo / Xanomeline Low Dose 54mg / High Dose 81mg)
- Realistic distributions: ages 51–85, mixed sex/race/ethnicity
- **10 visits** per subject (Screening → Week 26)
- 8 lab tests × 10 visits × 254 subjects = **~12,700 lab records**
- 6 vital signs × 10 visits × 254 subjects = **~9,500 vital records**
- Adverse events: 0–8 per subject, realistic SOC classification
- Concomitant medications: 0–5 per subject from common drug list
- ~15% discontinuation rate, ~2% death rate

### Using Real CDISC Pilot Data
To use the real CDISCPILOT01 data instead of synthetic:
1. Register at [cdisc.org](https://www.cdisc.org) (free)
2. Download the CDISCPILOT01 SDTM datasets
3. Place CSV/XPT exports in `data/raw/`
4. Run the pipeline notebooks

---

## 7. How to Run — Local

### Prerequisites
```
Python 3.9+
Java 8 or 11 (required by PySpark)
```

### Step 1 — Create virtual environment & install dependencies
```powershell
cd "C:\Users\Hanok Reddy\OneDrive\Desktop\pyspark_pro"

python -m venv venv
.\venv\Scripts\Activate.ps1

pip install pyspark==3.5.3 delta-spark==3.2.0 pytest
```

> **Note:** `delta-spark` version must match `pyspark` version. For PySpark 3.5.x use delta-spark 3.1.x.

### Step 2 — Generate synthetic data
```powershell
python data/generate_synthetic_data.py
```
This creates 8 CSV files in `data/raw/`.

### Step 3 — Set JAVA_HOME (if not set)
```powershell
$env:JAVA_HOME = "C:\Program Files\Java\jdk-11"   # adjust to your Java path
$env:PATH = "$env:JAVA_HOME\bin;$env:PATH"
```

### Step 4 — Run pipeline notebooks in order
Each notebook is a plain Python file. Run from the project root:

```powershell
# From project root with venv activated
python notebooks/01_ingestion.py
python notebooks/02_bronze_to_silver.py
python notebooks/03_silver_to_gold_sdtm.py
python notebooks/04_quality_checks.py
python notebooks/05_analysis_summary.py
```

### Step 5 — Run unit tests
```powershell
pytest tests/ -v
```

### Expected Output
After running all notebooks, your `data/delta/` folder will contain:
```
data/delta/
├── bronze/    dm/  ae/  lb/  vs/  ex/  cm/  mh/  ds/
├── silver/    dm/  ae/  lb/  vs/  ex/  cm/  mh/  ds/
└── gold/
    ├── sdtm/  dm/  ae/  lb/  vs/  ex/  cm/  mh/  ds/
    └── quality_report/
```

---

## 8. How to Run — Databricks

### Step 1 — Set up Databricks Community Edition
1. Sign up at [community.cloud.databricks.com](https://community.cloud.databricks.com/) (free)
2. Create a cluster:
   - **Runtime:** Databricks Runtime 13.x or 14.x (includes Delta Lake & PySpark)
   - **Node type:** Single node (Community Edition)
   - Delta Lake is pre-installed — no extra packages needed

### Step 2 — Upload source files
Upload the following to your Databricks workspace:
```
Repos or Workspace → Import
  notebooks/  → /Users/{your-email}/sdtm_pipeline/notebooks/
  src/        → /Users/{your-email}/sdtm_pipeline/src/
  config/     → /Users/{your-email}/sdtm_pipeline/config/
```

Upload raw CSVs to DBFS:
```
Data → DBFS → Upload → /FileStore/raw/clinical/
  Upload: dm.csv, ae.csv, lb.csv, vs.csv, ex.csv, cm.csv, mh.csv, ds.csv
```

### Step 3 — Update paths in notebooks
Change the path constants at the top of each notebook:

```python
# Change FROM (local):
RAW_PATH    = "../data/raw"
BRONZE_BASE = "../data/delta/bronze"

# Change TO (Databricks):
RAW_PATH    = "dbfs:/FileStore/raw/clinical"
BRONZE_BASE = "dbfs:/user/hive/warehouse/bronze"
```

Also update `sys.path.insert` lines to point to your workspace `src/` folder, or use `%run`:
```python
# At top of each notebook replace sys.path.insert with:
# %run /Users/{your-email}/sdtm_pipeline/src/utils
# %run /Users/{your-email}/sdtm_pipeline/src/sdtm_mappings
```

### Step 4 — Run notebooks in order
In the Databricks UI, open and run each notebook sequentially:
1. `01_ingestion`
2. `02_bronze_to_silver`
3. `03_silver_to_gold_sdtm`
4. `04_quality_checks`
5. `05_analysis_summary`

Use **Run All** or execute cells one by one to see intermediate results.

### Step 5 — Explore Delta tables with SQL
In a new notebook or the SQL editor:
```sql
-- View Gold DM domain
SELECT * FROM delta.`dbfs:/user/hive/warehouse/gold/sdtm/dm` LIMIT 10;

-- Delta time travel — view previous version
SELECT * FROM delta.`dbfs:/user/hive/warehouse/gold/sdtm/dm` VERSION AS OF 0;

-- Show table history
DESCRIBE HISTORY delta.`dbfs:/user/hive/warehouse/gold/sdtm/dm`;
```

---

## 9. Quality / Conformance Rules

The conformance engine in `src/quality_rules.py` implements 7 rule categories per SDTM IG:

| Rule ID | Severity | Description |
|---------|----------|-------------|
| **SD001** | ERROR | Required variable missing from domain dataset |
| **SD002** | ERROR | Value not in CDISC Controlled Terminology (e.g., SEX not in `{M, F, U}`) |
| **SD003** | ERROR | Duplicate key variable combination within a domain |
| **SD004** | ERROR | Date variable does not conform to ISO 8601 format (`YYYY-MM-DD`) |
| **SD005** | ERROR | USUBJID in domain not found in DM (referential integrity failure) |
| **SD006** | WARNING | End date precedes start date (e.g., AEENDTC < AESTDTC) |
| **SD007** | WARNING | AE start date before subject's study reference start date (DM.RFSTDTC) |

### Quality Report Output Format
```
+--------+-------+--------+--------------------------------------------------+------------+
|domain  |rule_id|severity|message                                           |record_count|
+--------+-------+--------+--------------------------------------------------+------------+
|DM      |SD002  |ERROR   |DM.SEX has 0 values not in CDISC CT: [M, F, U]   |0           |
|AE      |SD007  |WARNING |AE: 3 records where AESTDTC < DM.RFSTDTC         |3           |
+--------+-------+--------+--------------------------------------------------+------------+
```

---

## 10. Clinical Analysis Outputs

| Table | Description |
|-------|-------------|
| **Table 14.1** | Subject Disposition — completed/discontinued/death by treatment arm |
| **Table 14.2** | Demographics — mean age, SD, sex distribution, race breakdown by arm |
| **Table 16.2** | AE Frequency — subjects with event (%) by System Organ Class & Preferred Term |
| **AE Severity** | Adverse events by MILD/MODERATE/SEVERE and Serious AE (SAE) counts |
| **Table 16.4** | Lab Shift Table — mean baseline vs Week 26 with mean change per arm |
| **VS Trend** | Systolic blood pressure mean over 10 visits by treatment arm |
| **EX Summary** | Treatment exposure — mean duration days, dose, route per arm |

---

## 11. Tech Stack

| Component | Technology |
|-----------|------------|
| **Compute** | Apache PySpark 3.5.3 |
| **Platform** | Databricks (Community Edition) |
| **Storage Format** | Delta Lake 3.2 |
| **Architecture** | Medallion (Bronze / Silver / Gold) |
| **Clinical Standard** | CDISC SDTM IG 3.4 |
| **Controlled Terminology** | CDISC CT 2023-12-15 |
| **Language** | Python 3.9+ |
| **Testing** | pytest |
| **Version Control** | Git |

---

## 12. Resume Bullet Points

> Copy and tailor these for your resume:

- Designed and implemented an end-to-end clinical data pipeline using **PySpark and Databricks**, transforming raw clinical trial data into **8 SDTM-compliant domains** following **CDISC SDTM IG 3.4** standards for a 254-subject study (CDISCPILOT01)

- Built a **medallion architecture (Bronze/Silver/Gold)** with **Delta Lake**, implementing schema enforcement, date standardization (ISO 8601), controlled terminology validation, and data versioning with time-travel queries

- Developed an automated **SDTM conformance engine** (7 rule categories) validating required variables, CDISC controlled terminology, referential integrity across domains, and cross-domain date logic — producing structured quality reports mimicking **Pinnacle 21**

- Produced standard clinical trial analysis tables including **subject disposition (Table 14.1), AE frequency by SOC/PT (Table 16.2), and lab shift tables (Table 16.4)** using PySpark DataFrame joins across SDTM domains

- Wrote **pytest unit tests** covering all 8 SDTM domain transformation functions, validating controlled terminology enforcement, data type casting, and USUBJID consistency
