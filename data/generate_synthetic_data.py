"""
generate_synthetic_data.py
Generates synthetic CDISCPILOT01-style clinical trial CSVs into data/raw/.
Run once locally before uploading to DBFS / running pipeline.
"""

import csv
import random
import os
from datetime import date, timedelta

random.seed(42)

STUDYID      = "CDISCPILOT01"
RAW_DIR      = os.path.join(os.path.dirname(__file__), "raw")
os.makedirs(RAW_DIR, exist_ok=True)

SITES        = ["001", "002", "003", "004", "005"]
ARMS         = [("A", "Placebo"), ("B", "Xanomeline Low Dose"), ("C", "Xanomeline High Dose")]
SEXES        = ["M", "F"]
RACES        = ["WHITE", "BLACK OR AFRICAN AMERICAN", "ASIAN", "AMERICAN INDIAN OR ALASKA NATIVE", "OTHER"]
N_SUBJECTS   = 254   # mirrors real CDISCPILOT01 size

STUDY_START  = date(2013, 1, 14)
STUDY_END    = date(2014, 3, 1)

AE_TERMS = [
    ("APPLICATION SITE PRURITUS", "Skin disorders"),
    ("ERYTHEMA", "Skin disorders"),
    ("NAUSEA", "Gastrointestinal disorders"),
    ("DIZZINESS", "Nervous system disorders"),
    ("HEADACHE", "Nervous system disorders"),
    ("FATIGUE", "General disorders"),
    ("VOMITING", "Gastrointestinal disorders"),
    ("DIARRHOEA", "Gastrointestinal disorders"),
    ("INSOMNIA", "Psychiatric disorders"),
    ("FALL", "Injury, poisoning and procedural complications"),
]

LAB_TESTS = [
    ("ALT",  "Alanine Aminotransferase",   "U/L"),
    ("AST",  "Aspartate Aminotransferase",  "U/L"),
    ("BILI", "Bilirubin",                   "umol/L"),
    ("CREAT","Creatinine",                  "umol/L"),
    ("HGB",  "Hemoglobin",                  "g/dL"),
    ("WBC",  "White Blood Cell Count",      "10^9/L"),
    ("GLUC", "Glucose",                     "mmol/L"),
    ("CHOL", "Cholesterol",                 "mmol/L"),
]

VITAL_TESTS = [
    ("SYSBP",  "Systolic Blood Pressure",  "mmHg"),
    ("DIABP",  "Diastolic Blood Pressure", "mmHg"),
    ("PULSE",  "Pulse Rate",               "beats/min"),
    ("WEIGHT", "Weight",                   "kg"),
    ("HEIGHT", "Height",                   "cm"),
    ("TEMP",   "Temperature",              "C"),
]

VISITS = [
    (1,  "SCREENING 1",      -14),
    (2,  "BASELINE",           0),
    (3,  "WEEK 2",            14),
    (4,  "WEEK 4",            28),
    (5,  "WEEK 8",            56),
    (6,  "WEEK 12",           84),
    (7,  "WEEK 16",          112),
    (8,  "WEEK 20",          140),
    (9,  "WEEK 24",          168),
    (10, "WEEK 26",          182),
]

MEDS = [
    "ASPIRIN", "METFORMIN", "LISINOPRIL", "ATORVASTATIN",
    "OMEPRAZOLE", "AMLODIPINE", "WARFARIN", "FUROSEMIDE",
]

MH_TERMS = [
    ("HYPERTENSION", "Vascular disorders"),
    ("DIABETES MELLITUS", "Endocrine disorders"),
    ("HYPERCHOLESTEROLAEMIA", "Metabolism disorders"),
    ("OSTEOARTHRITIS", "Musculoskeletal disorders"),
    ("DEPRESSION", "Psychiatric disorders"),
    ("CORONARY ARTERY DISEASE", "Cardiac disorders"),
]


def fmt_date(d):
    return d.strftime("%Y-%m-%d")


def rand_date(start, end):
    delta = (end - start).days
    return start + timedelta(days=random.randint(0, delta))


def write_csv(filename, rows, fieldnames):
    path = os.path.join(RAW_DIR, filename)
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=fieldnames)
        w.writeheader()
        w.writerows(rows)
    print(f"  Written: {filename}  ({len(rows)} rows)")


# ── Subjects ──────────────────────────────────────────────────────────────────
subjects = []
for i in range(1, N_SUBJECTS + 1):
    site  = random.choice(SITES)
    subjid = f"{i:04d}"
    arm   = random.choice(ARMS)
    rfstdtc = rand_date(STUDY_START, STUDY_START + timedelta(days=60))
    rfendtc = rfstdtc + timedelta(days=random.randint(14, 182))
    rfendtc = min(rfendtc, STUDY_END)
    died   = random.random() < 0.02
    disc   = (not died) and random.random() < 0.15

    subjects.append({
        "STUDYID": STUDYID,
        "SITEID":  site,
        "SUBJID":  subjid,
        "USUBJID": f"{STUDYID}-{site}-{subjid}",
        "AGE":     random.randint(51, 85),
        "AGEU":    "YEARS",
        "SEX":     random.choice(SEXES),
        "RACE":    random.choice(RACES),
        "ETHNIC":  random.choice(["HISPANIC OR LATINO", "NOT HISPANIC OR LATINO"]),
        "ARMCD":   arm[0],
        "ARM":     arm[1],
        "ACTARMCD": arm[0],
        "ACTARM":  arm[1],
        "RFSTDTC": fmt_date(rfstdtc),
        "RFENDTC": fmt_date(rfendtc),
        "DTHFL":   "Y" if died else "",
        "DTHDTC":  fmt_date(rfendtc) if died else "",
        "_disc":   disc,
        "_died":   died,
        "_rfstdtc_dt": rfstdtc,
        "_rfendtc_dt": rfendtc,
    })


# ── DM ────────────────────────────────────────────────────────────────────────
print("Generating DM...")
dm_fields = ["STUDYID","SITEID","SUBJID","USUBJID","AGE","AGEU","SEX","RACE",
             "ETHNIC","ARMCD","ARM","ACTARMCD","ACTARM","RFSTDTC","RFENDTC","DTHFL","DTHDTC"]
dm_rows = [{f: s[f] for f in dm_fields} for s in subjects]
write_csv("dm.csv", dm_rows, dm_fields)


# ── DS ────────────────────────────────────────────────────────────────────────
print("Generating DS...")
ds_rows = []
for s in subjects:
    if s["_died"]:
        ds_rows.append({
            "STUDYID": STUDYID, "USUBJID": s["USUBJID"],
            "DSTERM": "DEATH", "DSDECOD": "DEATH",
            "DSCAT": "DISPOSITION EVENT", "DSSCAT": "",
            "DSSTDTC": s["DTHDTC"],
        })
    elif s["_disc"]:
        reason = random.choice(["ADVERSE EVENT","WITHDRAWAL BY SUBJECT","PROTOCOL DEVIATION","LACK OF EFFICACY"])
        ds_rows.append({
            "STUDYID": STUDYID, "USUBJID": s["USUBJID"],
            "DSTERM": reason, "DSDECOD": reason,
            "DSCAT": "DISPOSITION EVENT", "DSSCAT": "STUDY DISCONTINUATION",
            "DSSTDTC": fmt_date(rand_date(s["_rfstdtc_dt"], s["_rfendtc_dt"])),
        })
    else:
        ds_rows.append({
            "STUDYID": STUDYID, "USUBJID": s["USUBJID"],
            "DSTERM": "COMPLETED", "DSDECOD": "COMPLETED",
            "DSCAT": "DISPOSITION EVENT", "DSSCAT": "STUDY COMPLETION",
            "DSSTDTC": s["RFENDTC"],
        })

ds_fields = ["STUDYID","USUBJID","DSTERM","DSDECOD","DSCAT","DSSCAT","DSSTDTC"]
write_csv("ds.csv", ds_rows, ds_fields)


# ── AE ────────────────────────────────────────────────────────────────────────
print("Generating AE...")
severities = ["MILD", "MODERATE", "SEVERE"]
ae_rows = []
aeseq  = {}
for s in subjects:
    n_aes = random.randint(0, 8)
    for _ in range(n_aes):
        term, soc = random.choice(AE_TERMS)
        aestdtc = rand_date(s["_rfstdtc_dt"], s["_rfendtc_dt"])
        aeendtc = aestdtc + timedelta(days=random.randint(1, 30))
        aeendtc = min(aeendtc, s["_rfendtc_dt"])
        aeseq[s["USUBJID"]] = aeseq.get(s["USUBJID"], 0) + 1
        sev = random.choice(severities)
        ae_rows.append({
            "STUDYID":  STUDYID,
            "USUBJID":  s["USUBJID"],
            "AESEQ":    aeseq[s["USUBJID"]],
            "AETERM":   term,
            "AEDECOD":  term,
            "AEBODSYS": soc,
            "AESTDTC":  fmt_date(aestdtc),
            "AEENDTC":  fmt_date(aeendtc),
            "AESEV":    sev,
            "AESER":    "Y" if sev == "SEVERE" and random.random() < 0.3 else "N",
            "AEREL":    random.choice(["RELATED", "NOT RELATED", "POSSIBLY RELATED"]),
            "AEOUT":    random.choice(["RECOVERED/RESOLVED", "NOT RECOVERED/NOT RESOLVED", "RECOVERING/RESOLVING"]),
            "AESTDY":   (aestdtc - s["_rfstdtc_dt"]).days + 1,
        })

ae_fields = ["STUDYID","USUBJID","AESEQ","AETERM","AEDECOD","AEBODSYS",
             "AESTDTC","AEENDTC","AESEV","AESER","AEREL","AEOUT","AESTDY"]
write_csv("ae.csv", ae_rows, ae_fields)


# ── LB ────────────────────────────────────────────────────────────────────────
print("Generating LB...")
lab_normals = {
    "ALT":   (7,  56,  10,  8),
    "AST":   (10, 40,  10,  8),
    "BILI":  (3,  20,  2,   2),
    "CREAT": (53, 106, 10,  8),
    "HGB":   (12, 17,  0.5, 0.3),
    "WBC":   (4,  11,  0.5, 0.3),
    "GLUC":  (4,  7,   0.3, 0.2),
    "CHOL":  (4,  6,   0.3, 0.2),
}
lb_rows = []
lbseq = {}
for s in subjects:
    for visitnum, visitname, day_offset in VISITS:
        visit_dt = s["_rfstdtc_dt"] + timedelta(days=day_offset)
        if visit_dt > s["_rfendtc_dt"]:
            break
        for testcd, test, unit in LAB_TESTS:
            lo, hi, sd, delta = lab_normals[testcd]
            base = random.uniform(lo, hi)
            val  = round(base + random.gauss(0, sd), 2)
            lbseq[s["USUBJID"]] = lbseq.get(s["USUBJID"], 0) + 1
            lb_rows.append({
                "STUDYID":  STUDYID,
                "USUBJID":  s["USUBJID"],
                "LBSEQ":    lbseq[s["USUBJID"]],
                "VISITNUM": visitnum,
                "VISIT":    visitname,
                "LBTESTCD": testcd,
                "LBTEST":   test,
                "LBORRES":  str(val),
                "LBORRESU": unit,
                "LBSTRESN": val,
                "LBSTRESU": unit,
                "LBBLFL":   "Y" if visitnum == 2 else "",
                "LBDTC":    fmt_date(visit_dt),
                "LBDY":     day_offset + 1 if day_offset >= 0 else day_offset,
            })

lb_fields = ["STUDYID","USUBJID","LBSEQ","VISITNUM","VISIT","LBTESTCD","LBTEST",
             "LBORRES","LBORRESU","LBSTRESN","LBSTRESU","LBBLFL","LBDTC","LBDY"]
write_csv("lb.csv", lb_rows, lb_fields)


# ── VS ────────────────────────────────────────────────────────────────────────
print("Generating VS...")
vs_normals = {
    "SYSBP":  (110, 140, 5),
    "DIABP":  (60,  90,  4),
    "PULSE":  (60,  100, 5),
    "WEIGHT": (55,  95,  1),
    "HEIGHT": (155, 185, 0),
    "TEMP":   (36,  37.5, 0.1),
}
vs_rows = []
vsseq = {}
for s in subjects:
    height = round(random.uniform(155, 185), 1)
    for visitnum, visitname, day_offset in VISITS:
        visit_dt = s["_rfstdtc_dt"] + timedelta(days=day_offset)
        if visit_dt > s["_rfendtc_dt"]:
            break
        for testcd, test, unit in VITAL_TESTS:
            lo, hi, sd = vs_normals[testcd]
            if testcd == "HEIGHT":
                val = height
            else:
                val = round(random.uniform(lo, hi) + random.gauss(0, sd), 1)
            vsseq[s["USUBJID"]] = vsseq.get(s["USUBJID"], 0) + 1
            vs_rows.append({
                "STUDYID":  STUDYID,
                "USUBJID":  s["USUBJID"],
                "VSSEQ":    vsseq[s["USUBJID"]],
                "VISITNUM": visitnum,
                "VISIT":    visitname,
                "VSTESTCD": testcd,
                "VSTEST":   test,
                "VSORRES":  str(val),
                "VSORRESU": unit,
                "VSSTRESN": val,
                "VSSTRESU": unit,
                "VSBLFL":   "Y" if visitnum == 2 else "",
                "VSDTC":    fmt_date(visit_dt),
                "VSDY":     day_offset + 1 if day_offset >= 0 else day_offset,
            })

vs_fields = ["STUDYID","USUBJID","VSSEQ","VISITNUM","VISIT","VSTESTCD","VSTEST",
             "VSORRES","VSORRESU","VSSTRESN","VSSTRESU","VSBLFL","VSDTC","VSDY"]
write_csv("vs.csv", vs_rows, vs_fields)


# ── EX ────────────────────────────────────────────────────────────────────────
print("Generating EX...")
ex_rows = []
exseq = {}
dose_map = {"A": (0, "mg"), "B": (54, "mg"), "C": (81, "mg")}
for s in subjects:
    armcd = s["ARMCD"]
    dose, unit = dose_map[armcd]
    trt = s["ARM"]
    exseq[s["USUBJID"]] = exseq.get(s["USUBJID"], 0) + 1
    ex_rows.append({
        "STUDYID":  STUDYID,
        "USUBJID":  s["USUBJID"],
        "EXSEQ":    exseq[s["USUBJID"]],
        "EXTRT":    trt,
        "EXDOSE":   dose,
        "EXDOSU":   unit,
        "EXDOSFRQ": "QD",
        "EXROUTE":  "TRANSDERMAL",
        "EXSTDTC":  s["RFSTDTC"],
        "EXENDTC":  s["RFENDTC"],
    })

ex_fields = ["STUDYID","USUBJID","EXSEQ","EXTRT","EXDOSE","EXDOSU","EXDOSFRQ","EXROUTE","EXSTDTC","EXENDTC"]
write_csv("ex.csv", ex_rows, ex_fields)


# ── CM ────────────────────────────────────────────────────────────────────────
print("Generating CM...")
cm_rows = []
cmseq = {}
for s in subjects:
    n_meds = random.randint(0, 5)
    meds = random.sample(MEDS, min(n_meds, len(MEDS)))
    for med in meds:
        cmseq[s["USUBJID"]] = cmseq.get(s["USUBJID"], 0) + 1
        cmstdtc = rand_date(s["_rfstdtc_dt"] - timedelta(days=365), s["_rfstdtc_dt"])
        ongoing  = random.random() < 0.4
        cmendtc  = "" if ongoing else fmt_date(rand_date(s["_rfstdtc_dt"], s["_rfendtc_dt"]))
        cm_rows.append({
            "STUDYID":  STUDYID,
            "USUBJID":  s["USUBJID"],
            "CMSEQ":    cmseq[s["USUBJID"]],
            "CMTRT":    med,
            "CMDECOD":  med,
            "CMCAT":    "PRIOR AND CONCOMITANT MEDICATIONS",
            "CMSTDTC":  fmt_date(cmstdtc),
            "CMENDTC":  cmendtc,
            "CMONGOING": "Y" if ongoing else "N",
        })

cm_fields = ["STUDYID","USUBJID","CMSEQ","CMTRT","CMDECOD","CMCAT","CMSTDTC","CMENDTC","CMONGOING"]
write_csv("cm.csv", cm_rows, cm_fields)


# ── MH ────────────────────────────────────────────────────────────────────────
print("Generating MH...")
mh_rows = []
mhseq = {}
for s in subjects:
    n_mh = random.randint(0, 4)
    conditions = random.sample(MH_TERMS, min(n_mh, len(MH_TERMS)))
    for term, bodsys in conditions:
        mhseq[s["USUBJID"]] = mhseq.get(s["USUBJID"], 0) + 1
        onset = s["_rfstdtc_dt"] - timedelta(days=random.randint(30, 3650))
        mh_rows.append({
            "STUDYID":  STUDYID,
            "USUBJID":  s["USUBJID"],
            "MHSEQ":    mhseq[s["USUBJID"]],
            "MHTERM":   term,
            "MHDECOD":  term,
            "MHBODSYS": bodsys,
            "MHSTDTC":  fmt_date(onset),
            "MHPRESP":  "Y",
            "MHOCCUR":  "Y",
        })

mh_fields = ["STUDYID","USUBJID","MHSEQ","MHTERM","MHDECOD","MHBODSYS","MHSTDTC","MHPRESP","MHOCCUR"]
write_csv("mh.csv", mh_rows, mh_fields)


print(f"\nAll synthetic data written to: {RAW_DIR}")
print(f"  Subjects: {N_SUBJECTS}")
print(f"  AE records: {len(ae_rows)}")
print(f"  LB records: {len(lb_rows)}")
print(f"  VS records: {len(vs_rows)}")
