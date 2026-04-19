"""
controlled_terms.py
CDISC Controlled Terminology (CT) for SDTM domains used in this project.
Source: CDISC Controlled Terminology 2023-12-15 release.
"""

# ── SEX ───────────────────────────────────────────────────────────────────────
SEX_CT = {"M", "F", "U", "UNDIFFERENTIATED"}

# ── RACE ──────────────────────────────────────────────────────────────────────
RACE_CT = {
    "WHITE",
    "BLACK OR AFRICAN AMERICAN",
    "ASIAN",
    "AMERICAN INDIAN OR ALASKA NATIVE",
    "NATIVE HAWAIIAN OR OTHER PACIFIC ISLANDER",
    "MULTIPLE",
    "OTHER",
    "UNKNOWN",
    "NOT REPORTED",
}

# ── ETHNIC ────────────────────────────────────────────────────────────────────
ETHNIC_CT = {
    "HISPANIC OR LATINO",
    "NOT HISPANIC OR LATINO",
    "UNKNOWN",
    "NOT REPORTED",
}

# ── AGEU ──────────────────────────────────────────────────────────────────────
AGEU_CT = {"YEARS", "MONTHS", "WEEKS", "DAYS", "HOURS"}

# ── AE Severity ───────────────────────────────────────────────────────────────
AESEV_CT = {"MILD", "MODERATE", "SEVERE"}

# ── AE Serious ────────────────────────────────────────────────────────────────
NY_CT = {"Y", "N"}  # shared Yes/No flag

# ── AE Relationship ───────────────────────────────────────────────────────────
AEREL_CT = {
    "RELATED",
    "NOT RELATED",
    "POSSIBLY RELATED",
    "PROBABLY RELATED",
    "UNLIKELY RELATED",
    "UNASSESSABLE/UNCLASSIFIABLE",
}

# ── AE Outcome ────────────────────────────────────────────────────────────────
AEOUT_CT = {
    "RECOVERED/RESOLVED",
    "NOT RECOVERED/NOT RESOLVED",
    "RECOVERING/RESOLVING",
    "RECOVERED/RESOLVED WITH SEQUELAE",
    "FATAL",
    "UNKNOWN",
}

# ── DS Decode ─────────────────────────────────────────────────────────────────
DSDECOD_CT = {
    "COMPLETED",
    "ADVERSE EVENT",
    "DEATH",
    "WITHDRAWAL BY SUBJECT",
    "PROTOCOL DEVIATION",
    "LACK OF EFFICACY",
    "LOST TO FOLLOW-UP",
    "PHYSICIAN DECISION",
    "SPONSOR DECISION",
    "PROGRESSIVE DISEASE",
}

# ── DSCAT ─────────────────────────────────────────────────────────────────────
DSCAT_CT = {"DISPOSITION EVENT", "PROTOCOL MILESTONE"}

# ── EX Route ──────────────────────────────────────────────────────────────────
EXROUTE_CT = {
    "ORAL",
    "TRANSDERMAL",
    "INTRAVENOUS",
    "SUBCUTANEOUS",
    "INTRAMUSCULAR",
    "TOPICAL",
    "INHALATION",
    "NASAL",
}

# ── EX Frequency ──────────────────────────────────────────────────────────────
EXDOSFRQ_CT = {"QD", "BID", "TID", "QID", "Q2W", "Q4W", "Q8W", "ONCE", "PRN"}

# ── MH Occur ──────────────────────────────────────────────────────────────────
MHOCCUR_CT = {"Y", "N", "UNKNOWN"}


# Map of (domain, variable) -> valid controlled term set
DOMAIN_CT_MAP = {
    ("DM",  "SEX"):      SEX_CT,
    ("DM",  "RACE"):     RACE_CT,
    ("DM",  "ETHNIC"):   ETHNIC_CT,
    ("DM",  "AGEU"):     AGEU_CT,
    ("AE",  "AESEV"):    AESEV_CT,
    ("AE",  "AESER"):    NY_CT,
    ("AE",  "AEREL"):    AEREL_CT,
    ("AE",  "AEOUT"):    AEOUT_CT,
    ("DS",  "DSDECOD"):  DSDECOD_CT,
    ("DS",  "DSCAT"):    DSCAT_CT,
    ("EX",  "EXROUTE"):  EXROUTE_CT,
    ("EX",  "EXDOSFRQ"): EXDOSFRQ_CT,
    ("CM",  "CMONGOING"): NY_CT,
    ("MH",  "MHOCCUR"):  MHOCCUR_CT,
    ("MH",  "MHPRESP"):  {"Y"},
}
