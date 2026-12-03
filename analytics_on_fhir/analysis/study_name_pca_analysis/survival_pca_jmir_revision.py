import sys
from pathlib import Path

import numpy as np
import pandas as pd
from IPython.display import display
from lifelines import CoxPHFitter
from tableone import TableOne

from analytics_on_fhir.analysis.utils.load_multisite_parquets import (
    build_all_obds_paths,
    load_multisite_parquets_from_paths,
)
from analytics_on_fhir.analysis.utils.survival_utils import (
    extend_followup_times,
    finalize_km_cohort,
    km_lifeline,
    latest_per_condition,
    load_and_clean_base_data,
    median_iqr,
    plot_survival_cohort,
    process_survival_events,
)

# 1. KONFIGURATION PCA STUDIE

report = {}
sites = "UKER, TUM, UKA, LMU, UKW"
ASSERTED_MIN, ASSERTED_MAX = 2017, 2023
EXTEND_FOLLOWUP = True

DIR_PCA = Path(
    "/home/coder/git/onco-analytics-on-fhir/analytics_on_fhir/analysis/"
    "study_name_pca_analysis/pca1_data_allsites"
)

pca_base_config = {
    "obds": {
        "file": "df_c61_conditions_patients_death_gleason_met_clean_deidentified.parquet",
        "subdir": "parquet",
    },
    "vitalstatus": {
        "file": "df_vitalstatus_deidentified.parquet",
        "subdir": "parquet",
        "date_col": "months_between_asserted_effective_dateTime",
        "output_col": "vitalstatus_months",
    },
    "tnm_m": {
        "file": "df_m_tnm_deidentified.parquet",
        "subdir": "parquet",
        "date_col": "months_between_asserted_m_tnm_date",
        "output_col": "tnm_m_months",
    },
    "labs": {
        "file": "df_mii_labs_asserted_deidentified.parquet",
        "subdir": "parquet",
        "date_col": "months_between_asserted_effective_dateTime",
        "output_col": "lab_months",
    },
}


paths = build_all_obds_paths(base_dir=DIR_PCA, config=pca_base_config, sites=sites)
dfs = {key: load_multisite_parquets_from_paths(paths[key]) for key in pca_base_config}

# Pre-Processing PCA: Metastasen-Spalten entfernen, weil die exploden das dataset
# df_obds_raw = dfs["obds"]
# df_obds_pre = df_obds_raw.loc[
#     :, ~df_obds_raw.columns.str.contains("metastasis", case=False, na=False)
# ]
df_obds_pre = dfs["obds"]

# TNM-M FILTER - weil hier andere Jahrgänge mit drin sind
df_tnm_m = dfs["tnm_m"]
df_tnm_m["m_tnm_clean"] = df_tnm_m["m_tnm"].astype("string").str.strip()
df_tnm_m = df_tnm_m[df_tnm_m["asserted_year"] >= ASSERTED_MIN]
df_tnm_m = df_tnm_m[df_tnm_m["asserted_year"] <= ASSERTED_MAX]
dfs["tnm_m"] = df_tnm_m  # Zurückspeichern für die spätere Nutzung

# Kern-Funktion aufrufen (Keine target_entities nötig, da schon alles C61 ist)
df_obds_clean, df_obds_first_tumor = load_and_clean_base_data(
    df_obds=df_obds_pre,
    asserted_min=ASSERTED_MIN,
    asserted_max=ASSERTED_MAX,
    target_entities=None,
)

report[f"Initial tumor records (diagnosis year {ASSERTED_MIN} - {ASSERTED_MAX})"] = (
    df_obds_clean.shape[0]
)
report["Patients after first-tumor selection"] = df_obds_first_tumor.shape[0]


# 3. VITALSTATUS & EVENT-BERECHNUNG
df_vital_latest, df_join = process_survival_events(
    df_first_tumor=df_obds_first_tumor, df_vital=dfs["vitalstatus"]
)

report["Vital status records"] = dfs["vitalstatus"].shape[0]
report["Latest vital status records"] = df_vital_latest.shape[0]
report["Patients with non-negative follow-up time"] = df_vital_latest.shape[0]
report["Patients after join with follow-up data"] = df_join.shape[0]
report["C61 patients"] = (df_join["icd10_code"] == "C61").sum()


# 4. FOLLOW-UP ZEITEN VERLÄNGERN
if EXTEND_FOLLOWUP:
    # Lade alles aus dem PCA Ordner
    pca_ext_config = {
        "progressions": {
            "file": "df_progressions_deidentified.parquet",
            "subdir": "parquet",
            "date_col": "months_between_asserted_effective_dateTime",
            "output_col": "progression_months",
        },
        "tnm_t": {
            "file": "df_t_tnm_deidentified.parquet",
            "subdir": "parquet",
            "date_col": "months_between_asserted_t_tnm_date",
            "output_col": "tnm_t_months",
        },
        "tnm_n": {
            "file": "df_n_tnm_deidentified.parquet",
            "subdir": "parquet",
            "date_col": "months_between_asserted_n_tnm_date",
            "output_col": "tnm_n_months",
        },
        "tnm_uicc": {
            "file": "df_uicc_tnm_deidentified.parquet",
            "subdir": "parquet",
            "date_col": "months_between_asserted_uicc_tnm_date",
            "output_col": "tnm_uicc_months",
        },
        "ops_grouped": {
            "file": "df_ops_grouped_deidentified.parquet",
            "subdir": "parquet",
            "date_col": "months_between_asserted_therapy_start_date",
            "output_col": "op_months",
        },
        "radiotherapies": {
            "file": "df_radiotherapies_joined_deidentified.parquet",
            "subdir": "parquet",
            "date_col": "months_between_asserted_therapy_start_date",
            "output_col": "rt_months",
        },
        "systemtherapies": {
            "file": "df_system_therapies_deidentified.parquet",
            "subdir": "parquet",
            "date_col": "months_between_asserted_therapy_start_date",
            "output_col": "st_months",
        },
        "metastasis": {
            "file": "df_metastasis_deidentified.parquet",
            "subdir": "parquet",
            "date_col": "months_between_asserted_metastasis_date",
            "output_col": "metastasis_months",
        },
        "weitere_klassifikation": {
            "file": "df_weitere_klassifikation_deidentified.parquet",
            "subdir": "parquet",
            "date_col": "months_between_asserted_weitere_klassifikation_date",
            "output_col": "weitere_klassifikation_months",
        },
    }
    paths_pca = build_all_obds_paths(base_dir=DIR_PCA, config=pca_ext_config, sites=sites)
    dfs_pca = {key: load_multisite_parquets_from_paths(paths_pca[key]) for key in pca_ext_config}

    df_prog = dfs_pca["progressions"]
    print("\n" + "=" * 50)
    print("HASH MATCHING CHECK (PCA Cohort vs. PCA Progressions)")
    print("=" * 50)

    join_pats = set(df_join["patient_resource_id_hash"].dropna())
    prog_pats = set(df_prog["patient_resource_id_hash"].dropna())
    print(f"Unique Patients in PCA Cohort:     {len(join_pats):,}")
    print(f"Unique Patients in Progressions:   {len(prog_pats):,}")
    print(f"--> MATCHING PATIENTS:             {len(join_pats & prog_pats):,}")

    join_conds = set(df_join["condition_id_hash"].dropna())
    prog_conds = set(df_prog["condition_id_hash"].dropna())
    print(f"\nUnique Conditions in PCA Cohort:   {len(join_conds):,}")
    print(f"Unique Conditions in Progressions: {len(prog_conds):,}")
    print(f"--> MATCHING CONDITIONS:           {len(join_conds & prog_conds):,}")
    print("=" * 50 + "\n")

    df_join, ext_records_count = extend_followup_times(
        df_join=df_join,
        extension_dfs=dfs_pca,
        extension_config=pca_ext_config,
        df_tnm_m=dfs["tnm_m"],
    )

    report_string = "Latest other records (progressions,\nTNM, UICC, therapies, metastasis, other classification)"
    report[report_string] = ext_records_count


# GLEASON SCORE MISSING AUSSCHLIESSEN
# Wir machen das VOR den restlichen Survival-Filtern, direkt auf df_join
if "gleason_score" in df_join.columns:
    missing_gleason_count = df_join["gleason_score"].isna().sum()
    report["Excluded: gleason score missing"] = missing_gleason_count
    print("Excluded: gleason score missing:", missing_gleason_count)

    df_join = df_join.dropna(subset=["gleason_score"])

# 4 Kombinatorische Gruppen (Age x Grade) VOR survival cohort filter
conditions = [
    (df_join["age_at_diagnosis"] < 65) & (df_join["gleason_score"] >= 8),
    (df_join["age_at_diagnosis"] < 65) & (df_join["gleason_score"] < 8),
    (df_join["age_at_diagnosis"] >= 65) & (df_join["gleason_score"] >= 8),
    (df_join["age_at_diagnosis"] >= 65) & (df_join["gleason_score"] < 8),
]
df_join["cohort_control_4_groups"] = np.select(conditions, [1, 2, 3, 4], default=np.nan)

# Print counts für die 4 Gruppen
print("\n" + "=" * 30)
print("Distribution of 4-Groups before filtering survival cohort, after removing missing gleason:")
print("=" * 30)
group_map = {
    1: "young_high_grade",
    2: "young_low_grade",
    3: "old_high_grade",
    4: "old_low_grade",
    np.nan: "unclassified",
}
counts = df_join["cohort_control_4_groups"].value_counts(dropna=False)
for group_id, count in counts.items():
    label = group_map.get(group_id, "unknown")
    print(f"Group {group_id} ({label}): {count:,} patients")
print("=" * 30 + "\n")

# 5. FINALE KAPLAN-MEIER KOHORTE FILTERN
df_km, exclusion_counts = finalize_km_cohort(df_join)
report.update(exclusion_counts)


# ÜBERSCHREIBEN DES COHORT FLAGS
# 1 = young high grade (Alter < 65 UND Gleason >= 8)
# 0 = alle anderen (Control)
df_km["cohort_flag"] = np.where(
    (df_km["age_at_diagnosis"] < 65) & (df_km["gleason_score"] >= 8), 1, 0
)

report["Deceased patients (event=1)"] = df_km["event"].sum()
report["Censored patients (event=0) with follow-up information"] = (df_km["event"] == 0).sum()

if "cohort_flag" in df_km.columns:
    mask_cohort = df_km["cohort_flag"] == 1
    mask_control = df_km["cohort_flag"] == 0
    mask_event = df_km["event"] == 1

    report["Deceased patients: cohort"] = (mask_event & mask_cohort).sum()
    report["Deceased patients: control"] = (mask_event & mask_control).sum()
    report["Censored patients: cohort"] = (~mask_event & mask_cohort).sum()
    report["Censored patients: control"] = (~mask_event & mask_control).sum()


# 6. SUMMARY & PLOT
summary = pd.DataFrame.from_dict(report, orient="index", columns=["count"])
summary["pct"] = summary["count"] / report["Patients after join with follow-up data"] * 100
print(summary)

# median follow up
print("\n" + "=" * 50)
print("MEDIAN FOLLOW-UP TIME")
print("=" * 50)

fup_all = median_iqr(df_km["survival_time_months"])
print(
    f"Overall median follow-up: {fup_all['median']:.1f} months (IQR: {fup_all['q1']:.1f} - {fup_all['q3']:.1f})"
)

fup_cohort = median_iqr(df_km[df_km["cohort_flag"] == 1]["survival_time_months"])
print(
    f"Cohort median follow-up:  {fup_cohort['median']:.1f} months (IQR: {fup_cohort['q1']:.1f} - {fup_cohort['q3']:.1f})"
)

fup_control = median_iqr(df_km[df_km["cohort_flag"] == 0]["survival_time_months"])
print(
    f"Control median follow-up: {fup_control['median']:.1f} months (IQR: {fup_control['q1']:.1f} - {fup_control['q3']:.1f})"
)
print("=" * 50 + "\n")

# MEDIAN AGE KM COHORT BERECHNEN
print("\n" + "=" * 50)
print("MEDIAN AGE AT DIAGNOSIS")
print("=" * 50)

age_all = median_iqr(df_km["age_at_diagnosis"])
print(
    f"Overall median age: {age_all['median']:.1f} years (IQR: {age_all['q1']:.1f} - {age_all['q3']:.1f})"
)

age_cohort = median_iqr(df_km[df_km["cohort_flag"] == 1]["age_at_diagnosis"])
print(
    f"Cohort median age:  {age_cohort['median']:.1f} years (IQR: {age_cohort['q1']:.1f} - {age_cohort['q3']:.1f})"
)

age_control = median_iqr(df_km[df_km["cohort_flag"] == 0]["age_at_diagnosis"])
print(
    f"Control median age: {age_control['median']:.1f} years (IQR: {age_control['q1']:.1f} - {age_control['q3']:.1f})"
)
print("=" * 50 + "\n")

LEFT_STEPS = [
    f"Initial tumor records (diagnosis year {ASSERTED_MIN} - {ASSERTED_MAX})",
    "Patients after first-tumor selection",
]
RIGHT_STEPS = [
    "Latest vital status records",
    "Latest other records (progressions,\nTNM, UICC, therapies, metastasis, other classification)",
]
CENTER_STEPS = [
    "Patients after join with follow-up data",
    "Excluded: gleason score missing",
    "Excluded: unknown event status",
    "Excluded: survival time missing",
    "Excluded: survival time >100 years",
    "Excluded: negative survival time",
    "Excluded: discordant mortality records \n(vital_status code = L after is_deceased=True)",
    "Kaplan-Meier eligible cohort",
]

plot_survival_cohort(
    summary,
    title=f"C61 Survival Cohort: {sites} - diagnosis year {ASSERTED_MIN} - {ASSERTED_MAX}",
    left_steps=LEFT_STEPS,
    right_steps=RIGHT_STEPS,
    center_steps=CENTER_STEPS,
)



## NEU mithilfe GEMINI
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from lifelines import CoxPHFitter, KaplanMeierFitter
from lifelines.plotting import add_at_risk_counts
from tableone import TableOne


# ==============================================================================
# 7. STAGING (M, T, N) MERGEN & DATENVOLLSTÄNDIGKEIT PRÜFEN
# ==============================================================================

def extract_baseline_stage(df_stage, date_col, val_col, valid_pattern, out_col):
    """Extrahiert das höchste dokumentierte Stadium im Zeitfenster 0–4 Monate nach Diagnose."""
    df_tmp = df_stage.copy()
    if "asserted_year" in df_tmp.columns:
        df_tmp = df_tmp[
            (df_tmp["asserted_year"] >= ASSERTED_MIN)
            & (df_tmp["asserted_year"] <= ASSERTED_MAX)
        ]

    # Bereinigen (z.B. cT2a -> T2, pN1 -> N1; TX/NX/MX werden zu NaN)
    df_tmp[out_col] = (
        df_tmp[val_col]
        .astype("string")
        .str.strip()
        .str.upper()
        .str.extract(valid_pattern, expand=False)
    )
    df_tmp = df_tmp.dropna(subset=[out_col])

    # Zeitfenster 0–4 Monate nach Diagnose
    df_tmp = df_tmp[
        (df_tmp[date_col] >= 0) & (df_tmp[date_col] <= 4)
    ]

    # Höchstes Stadium pro condition_id_hash behalten
    df_unique = (
        df_tmp.sort_values(out_col, ascending=False)
        .groupby("condition_id_hash", as_index=False)[out_col]
        .first()
    )
    return df_unique


# 1) M-Stage (M0, M1, M1a, M1b, M1c; MX bleibt NaN)
df_m_unique = extract_baseline_stage(
    df_stage=dfs["tnm_m"],
    date_col="months_between_asserted_m_tnm_date",
    val_col="m_tnm",
    valid_pattern=r"^(M0|M1[ABC]?)$",
    out_col="m_tnm_doc",
)

# 2) T-Stage (T1–T4; TX/T0/Tis bleiben NaN)
t_val_col = "t_tnm" if "t_tnm" in dfs_pca["tnm_t"].columns else [
    c for c in dfs_pca["tnm_t"].columns if c.endswith("_tnm") and "date" not in c
][0]
df_t_unique = extract_baseline_stage(
    df_stage=dfs_pca["tnm_t"],
    date_col="months_between_asserted_t_tnm_date",
    val_col=t_val_col,
    valid_pattern=r"(T[1-4])",
    out_col="t_tnm_doc",
)

# 3) N-Stage (N0–N1; NX bleibt NaN)
n_val_col = "n_tnm" if "n_tnm" in dfs_pca["tnm_n"].columns else [
    c for c in dfs_pca["tnm_n"].columns if c.endswith("_tnm") and "date" not in c
][0]
df_n_unique = extract_baseline_stage(
    df_stage=dfs_pca["tnm_n"],
    date_col="months_between_asserted_n_tnm_date",
    val_col=n_val_col,
    valid_pattern=r"(N[0-1])",
    out_col="n_tnm_doc",
)

# Left-Join an KM-Kohorte (echte NaNs bleiben für Complete-Case-Audit erhalten!)
df_km_met = (
    df_km.merge(df_m_unique, on="condition_id_hash", how="left")
    .merge(df_t_unique, on="condition_id_hash", how="left")
    .merge(df_n_unique, on="condition_id_hash", how="left")
)

# Explizite Kategorie "no_documented_m" für das Hauptmodell (analog Original-Skript)
df_km_met["m_tnm_clean"] = df_km_met["m_tnm_doc"].fillna("no_documented_m")

# Year-Bins
if ASSERTED_MIN == 2017:
    bins, labels = [2016, 2020, 2023], ["2017-2020", "2021-2023"]
else:
    bins = [2009, 2012, 2016, 2020, 2023]
    labels = ["2010-2012", "2013-2016", "2017-2020", "2021-2023"]
df_km_met["year_bin"] = pd.cut(df_km_met["asserted_year"], bins=bins, labels=labels)

# 4 Gruppen definieren
conditions = [
    (df_km_met["age_at_diagnosis"] < 65) & (df_km_met["gleason_score"] >= 8),
    (df_km_met["age_at_diagnosis"] < 65) & (df_km_met["gleason_score"] < 8),
    (df_km_met["age_at_diagnosis"] >= 65) & (df_km_met["gleason_score"] >= 8),
    (df_km_met["age_at_diagnosis"] >= 65) & (df_km_met["gleason_score"] < 8),
]
df_km_met["cohort_control_4_groups"] = np.select(conditions, [1, 2, 3, 4], default=np.nan)


# --- 7A. KREUZTABELLE (AGE * GRADE GROUP) ---
print("\n" + "=" * 60)
print("AGE * GRADE GROUP KREUZTABELLE (KM-KOHORTE)")
print("=" * 60)
df_km_met["age_group_label"] = np.where(
    df_km_met["age_at_diagnosis"] < 65, "Younger <65", "Older >=65"
)
df_km_met["grade_group_label"] = np.where(
    df_km_met["gleason_score"] >= 8, "HighGrade (GS >=8)", "LowGrade (GS <8)"
)
crosstab_n = pd.crosstab(
    df_km_met["age_group_label"],
    df_km_met["grade_group_label"],
    margins=True,
    margins_name="Gesamt",
)
crosstab_pct = (
    pd.crosstab(
        df_km_met["age_group_label"],
        df_km_met["grade_group_label"],
        normalize="all",
        margins=True,
        margins_name="Gesamt",
    )
    * 100
).round(1)
print("\nAnzahl Patienten (n):")
print(crosstab_n)
print("\nAnteil an Gesamtkohorte (%):")
print(crosstab_pct)


# --- 7B. DATENVOLLSTÄNDIGKEITS-AUDIT (SORTIERT ABSTEIGEND NACH VOLLSTÄNDIGKEIT) ---
candidate_covariates = {
    "age_at_diagnosis": "Age at diagnosis",
    "asserted_year": "Diagnosis year",
    "gleason_score": "Gleason score",
    "m_tnm_doc": "M-stage (documented M0/M1)",
    "t_tnm_doc": "T-stage (documented T1–T4)",
    "n_tnm_doc": "N-stage (documented N0–N1)",
}

n_total_km = len(df_km_met)
completeness_rows = []
for col, label in candidate_covariates.items():
    n_valid = df_km_met[col].notna().sum()
    n_miss = n_total_km - n_valid
    completeness_rows.append(
        {
            "variable": col,
            "label": label,
            "n_valid": n_valid,
            "pct_valid": round(n_valid / n_total_km * 100, 1),
            "n_missing": n_miss,
            "pct_missing": round(n_miss / n_total_km * 100, 1),
        }
    )

df_completeness = pd.DataFrame(completeness_rows).sort_values(
    by="n_valid", ascending=False
).reset_index(drop=True)

print("\n" + "=" * 60)
print("DATENVOLLSTÄNDIGKEIT DER KOVARIATEN (ABSTEIGEND)")
print("=" * 60)
print(df_completeness.to_string(index=False))


# --- 7C. TABLE ONE (BASELINE CHARACTERISTICS) ---
cols_to_analyze = [
    "age_at_diagnosis",
    "gleason_score",
    "asserted_year",
    "year_bin",
    "m_tnm_clean",
    "t_tnm_doc",
    "n_tnm_doc",
]
cat_cols = ["gleason_score", "year_bin", "m_tnm_clean", "t_tnm_doc", "n_tnm_doc"]

table1 = TableOne(
    df_km_met,
    columns=cols_to_analyze,
    categorical=cat_cols,
    groupby="cohort_flag",
    pval=True,
    htest_name=True,
    rename={
        "age_at_diagnosis": "Age at Diagnosis",
        "gleason_score": "Gleason Score",
        "asserted_year": "Diagnosis Year",
        "year_bin": "Diagnosis Era",
        "m_tnm_clean": "M-Stage (incl. undocumented)",
        "t_tnm_doc": "T-Stage (documented)",
        "n_tnm_doc": "N-Stage (documented)",
    },
    sort=False,
)
print("\n--- Baseline Characteristics: Cohort vs. Control ---")
print(table1)


# --- 7D. R-READY CSV EXPORT (VOR ONE-HOT-ENCODING & VOR DROPNA) ---
group_label_map = {
    1: "young_high_grade",
    2: "young_low_grade",
    3: "old_high_grade",
    4: "old_low_grade",
}

df_r_export = df_km_met.copy()
df_r_export["gleason_score"] = (
    df_r_export["gleason_score"].astype(float).round().astype("Int64")
)
df_r_export["cohort_control_4_groups"] = (
    df_r_export["cohort_control_4_groups"].astype("Int64")
)
df_r_export["group_4_label"] = df_r_export["cohort_control_4_groups"].map(group_label_map)
df_r_export["cohort_label"] = np.where(
    df_r_export["cohort_flag"] == 1, "young_high_grade_cohort", "control"
)

export_cols = [
    "survival_time_months",
    "event",
    "cohort_flag",
    "cohort_label",
    "cohort_control_4_groups",
    "group_4_label",
    "age_at_diagnosis",
    "gleason_score",
    "asserted_year",
    "year_bin",
    "m_tnm_doc",      # Mit echten NAs für Complete-Case-Analyse
    "m_tnm_clean",    # Inkl. "no_documented_m"
    "t_tnm_doc",      # Mit echten NAs (T1-T4)
    "n_tnm_doc",      # Mit echten NAs (N0-N1)
]
for site_col in ["site", "source_site", "standort"]:
    if site_col in df_r_export.columns:
        export_cols.append(site_col)
        break

df_r_export = df_r_export[export_cols]
df_r_export.to_csv("pca_c61_cohort_for_r.csv", index=False, na_rep="NA")
print(f"\nR-Export gespeichert: pca_c61_cohort_for_r.csv ({len(df_r_export):,} Zeilen, {len(export_cols)} Spalten)")


# ==============================================================================
# 8. KAPLAN-MEIER & AGE-ADJUSTED SURVIVAL PLOTS (4-GROUPS, REF = YOUNG HIGH GRADE)
# ==============================================================================

# 8A. Unadjustierte KM-Plots (2 Gruppen & 4 Gruppen)
km_lifeline(
    data=df_km_met,
    event_col="event",
    time_col="survival_time_months",
    cat_col="cohort_flag",
    cat_names=[(1, "cohort"), (0, "control")],
    title=f"C61 OS Cohort vs Control, diagnosis year {ASSERTED_MIN}-{ASSERTED_MAX}, {sites}",
    stat=True,
    show_stat=True,
    xlim=(0, 109),
)

df_km_4g = df_km_met.dropna(subset=["cohort_control_4_groups"]).copy()
km_lifeline(
    data=df_km_4g,
    event_col="event",
    time_col="survival_time_months",
    cat_col="cohort_control_4_groups",
    cat_names=[
        (1, "young high grade (cohort)"),
        (2, "young low grade (control)"),
        (3, "old high grade (control)"),
        (4, "old low grade (control)"),
    ],
    title=f"C61 OS 4-Groups (Unadjusted), diagnosis year {ASSERTED_MIN}-{ASSERTED_MAX}, {sites}",
    stat=True,
    show_stat=True,
    xlim=(0, 109),
)

# 8B. Altersadjustierter 4-Gruppen-Plot (Referenz: Old High-Grade Control = HR 1.00)
def compute_marginal_survival_with_ci(cph_model, df_encoded, target_dummy_col, all_dummy_cols):
    feature_cols = list(cph_model.params_.index)
    beta = cph_model.params_.values
    cov_beta = cph_model.variance_matrix_.values
    norm_mean = cph_model._norm_mean.values

    X_cf = df_encoded[feature_cols].copy()
    for d_col in all_dummy_cols:
        X_cf[d_col] = 1 if d_col == target_dummy_col else 0

    surv_mat_df = cph_model.predict_survival_function(X_cf)
    times = surv_mat_df.index.values
    surv_mat = surv_mat_df.values
    s_mean = surv_mat.mean(axis=1)

    X_cf_centered = X_cf.values.astype(float) - norm_mean
    exp_eta_cf = np.exp(X_cf_centered @ beta)

    X_orig_centered = df_encoded[feature_cols].values.astype(float) - norm_mean
    exp_eta_orig = np.exp(X_orig_centered @ beta)

    H0 = cph_model.baseline_cumulative_hazard_.iloc[:, 0].values
    T_orig = df_encoded[cph_model.duration_col].values
    E_orig = df_encoded[cph_model.event_col].values

    event_times = np.sort(np.unique(T_orig[E_orig == 1]))
    dH0_var = np.zeros_like(event_times, dtype=float)
    for idx, t_ev in enumerate(event_times):
        d_j = np.sum((T_orig == t_ev) & (E_orig == 1))
        risk_sum = np.sum(exp_eta_orig[T_orig >= t_ev])
        dH0_var[idx] = d_j / (risk_sum**2)
    cum_H0_var = np.cumsum(dH0_var)
    pos = np.searchsorted(event_times, times, side="right") - 1
    var_H0 = np.where(pos >= 0, cum_H0_var[np.maximum(pos, 0)], 0.0)

    w_H0 = (surv_mat * exp_eta_cf[None, :]).mean(axis=1)
    var_from_H0 = (w_H0**2) * var_H0

    grad_beta = -H0[:, None] * (
        ((surv_mat * exp_eta_cf[None, :]) @ X_cf_centered) / X_cf_centered.shape[0]
    )
    var_from_beta = np.einsum("ti,ij,tj->t", grad_beta, cov_beta, grad_beta)

    se_s = np.sqrt(var_from_H0 + var_from_beta)

    eps = 1e-12
    s_clip = np.clip(s_mean, eps, 1.0 - eps)
    u = np.log(-np.log(s_clip))
    se_u = se_s / (s_clip * np.abs(np.log(s_clip)))

    ci_lower = np.exp(-np.exp(u + 1.96 * se_u))
    ci_upper = np.exp(-np.exp(u - 1.96 * se_u))
    ci_lower[0] = 1.0
    ci_upper[0] = 1.0

    return pd.DataFrame({"surv": s_mean, "lower": ci_lower, "upper": ci_upper}, index=times)


group_meta = {
    1: {"code": "young_high_grade_cohort", "label": "young high grade (cohort)", "color": "#393b79"},
    2: {"code": "young_low_grade_control", "label": "young low grade (control)", "color": "#9ec447"},
    3: {"code": "old_high_grade_control", "label": "old high grade (control)", "color": "#a6383a"},
    4: {"code": "old_low_grade_control", "label": "old low grade (control)", "color": "#de8ed1"},
}

# Old High-Grade Control (Gruppe 3) an Position 0 -> Referenz (HR = 1.00)
REF_GRP_ID = 3
ref_category_order = [
    group_meta[REF_GRP_ID]["code"],
    *[group_meta[k]["code"] for k in [1, 2, 3, 4] if k != REF_GRP_ID],
]

df_4g_age = df_km_met[
    ["survival_time_months", "event", "cohort_control_4_groups", "age_at_diagnosis"]
].dropna().copy()

df_4g_age["group_code"] = pd.Categorical(
    df_4g_age["cohort_control_4_groups"].map({k: v["code"] for k, v in group_meta.items()}),
    categories=ref_category_order,
    ordered=True,
)
df_4g_age_enc = pd.get_dummies(
    df_4g_age[["survival_time_months", "event", "age_at_diagnosis", "group_code"]],
    columns=["group_code"],
    drop_first=True,
    dtype=int,
)

cph_4g_age = CoxPHFitter()
cph_4g_age.fit(df_4g_age_enc, duration_col="survival_time_months", event_col="event")

fig, ax = plt.subplots(figsize=(9.0, 6.0))
total_n = len(df_4g_age)
dummy_cols = [c for c in cph_4g_age.params_.index if c.startswith("group_code_")]
kmf_list = []

for grp_id in [1, 2, 3, 4]:
    meta = group_meta[grp_id]
    grp_code = meta["code"]
    color = meta["color"]

    sub_df = df_4g_age[df_4g_age["cohort_control_4_groups"] == grp_id]
    n_grp = len(sub_df)
    pct_grp = (n_grp / total_n) * 100
    base_label = f"{meta['label']} n={n_grp} ({pct_grp:.1f}%)"

    kmf = KaplanMeierFitter()
    kmf.fit(sub_df["survival_time_months"], event_observed=sub_df["event"], label=base_label)
    kmf_list.append(kmf)

    target_col = None if grp_id == REF_GRP_ID else f"group_code_{grp_code}"
    surv_df = compute_marginal_survival_with_ci(cph_4g_age, df_4g_age_enc, target_col, dummy_cols)
    surv_plot = surv_df[surv_df.index <= 109].copy()
    if surv_plot.index[-1] < 109:
        last_row = surv_plot.iloc[[-1]].copy()
        last_row.index = [109.0]
        surv_plot = pd.concat([surv_plot, last_row])

    if grp_id == REF_GRP_ID:
        legend_label = f"{base_label} (Ref, HR 1.00)"
    else:
        hr = np.exp(cph_4g_age.params_[target_col])
        ci_l = np.exp(cph_4g_age.confidence_intervals_.loc[target_col].iloc[0])
        ci_u = np.exp(cph_4g_age.confidence_intervals_.loc[target_col].iloc[1])
        legend_label = f"{base_label} — aHR {hr:.2f} ({ci_l:.2f}-{ci_u:.2f})"

    ax.step(surv_plot.index, surv_plot["surv"], where="post", color=color, linewidth=1.6, label=legend_label)
    ax.fill_between(surv_plot.index, surv_plot["lower"], surv_plot["upper"], step="post", color=color, alpha=0.22)

    idx_60 = surv_df.index[surv_df.index <= 60][-1]
    ax.plot(60, surv_df.loc[idx_60, "surv"], marker="o", markersize=6, color=color, zorder=5)

ax.axvline(60, color="#5b9bd5", linestyle="--", linewidth=1.0, alpha=0.85, zorder=2)
ax.set_xlim(0, 109)
ax.set_ylim(0.0, 1.03)
ax.set_xticks(np.arange(0, 109, 12))
ax.set_yticks(np.arange(0.0, 1.01, 0.2))
ax.set_xlabel("Survival time [months]")
ax.set_ylabel("Age-adjusted survival probability")
ax.set_title(f"C61 Age-Adjusted OS 4-Groups, diagnosis year {ASSERTED_MIN}-{ASSERTED_MAX}, {sites}")
ax.grid(True, linestyle="--", alpha=0.5)
ax.legend(loc="lower left", frameon=True, fontsize=8.5)
#add_at_risk_counts(*kmf_list, ax=ax)
plt.tight_layout()
plt.show()

from lifelines.statistics import multivariate_logrank_test

# ==============================================================================
# 8A/8B KOMBINIERT: PANEL A (UNADJUSTED KM) & PANEL B (AGE-ADJUSTED) NEBENEINANDER
# ==============================================================================

df_km_4g = df_km_met.dropna(subset=["cohort_control_4_groups"]).copy()
total_n_4g = len(df_km_4g)

# Log-Rank-Test für Panel A (4 Gruppen)
lr_res = multivariate_logrank_test(
    df_km_4g["survival_time_months"],
    df_km_4g["cohort_control_4_groups"],
    df_km_4g["event"],
)
p_val_lr = lr_res.p_value
p_str_lr = "p < 0.001" if p_val_lr < 0.001 else f"p = {p_val_lr:.3f}"

fig, axes = plt.subplots(1, 2, figsize=(17.5, 6.2), sharey=True)
ax_a, ax_b = axes

# --- PANEL A: Unadjusted Kaplan-Meier (4 Groups) ---
for grp_id in [1, 2, 3, 4]:
    meta = group_meta[grp_id]
    color = meta["color"]
    sub_df = df_km_4g[df_km_4g["cohort_control_4_groups"] == grp_id]
    n_grp = len(sub_df)
    pct_grp = (n_grp / total_n_4g) * 100
    label_a = f"{meta['label']} n={n_grp} ({pct_grp:.1f}%)"

    kmf_a = KaplanMeierFitter()
    kmf_a.fit(
        sub_df["survival_time_months"],
        event_observed=sub_df["event"],
        label=label_a,
    )
    kmf_a.plot_survival_function(
        ax=ax_a,
        ci_show=True,
        color=color,
        linewidth=1.6,
        alpha=0.95,
    )

ax_a.set_xlim(0, 109)
ax_a.set_ylim(0.0, 1.03)
ax_a.set_xticks(np.arange(0, 109, 12))
ax_a.set_yticks(np.arange(0.0, 1.01, 0.2))
ax_a.set_xlabel("Survival time [months]")
ax_a.set_ylabel("Survival probability")
ax_a.set_title("A. Unadjusted Kaplan-Meier (4-Groups)", loc="left", fontweight="bold")
ax_a.grid(True, linestyle="--", alpha=0.5)
ax_a.legend(loc="lower left", frameon=True, fontsize=8.5)
ax_a.text(
    0.98,
    0.04,
    f"Log-rank {p_str_lr}",
    transform=ax_a.transAxes,
    ha="right",
    va="bottom",
    fontsize=9,
    bbox=dict(boxstyle="round,pad=0.3", facecolor="white", edgecolor="lightgray", alpha=0.9),
)

# --- PANEL B: Age-Adjusted OS (4 Groups, Ref = Old High-Grade Control) ---
dummy_cols = [c for c in cph_4g_age.params_.index if c.startswith("group_code_")]

for grp_id in [1, 2, 3, 4]:
    meta = group_meta[grp_id]
    grp_code = meta["code"]
    color = meta["color"]

    sub_df = df_4g_age[df_4g_age["cohort_control_4_groups"] == grp_id]
    n_grp = len(sub_df)
    pct_grp = (n_grp / total_n) * 100
    base_label = f"{meta['label']} n={n_grp} ({pct_grp:.1f}%)"

    target_col = None if grp_id == REF_GRP_ID else f"group_code_{grp_code}"
    surv_df = compute_marginal_survival_with_ci(
        cph_4g_age, df_4g_age_enc, target_col, dummy_cols
    )
    surv_plot = surv_df[surv_df.index <= 109].copy()
    if surv_plot.index[-1] < 109:
        last_row = surv_plot.iloc[[-1]].copy()
        last_row.index = [109.0]
        surv_plot = pd.concat([surv_plot, last_row])

    if grp_id == REF_GRP_ID:
        legend_label = f"{base_label} (Ref, HR 1.00)"
    else:
        hr = np.exp(cph_4g_age.params_[target_col])
        ci_l = np.exp(cph_4g_age.confidence_intervals_.loc[target_col].iloc[0])
        ci_u = np.exp(cph_4g_age.confidence_intervals_.loc[target_col].iloc[1])
        legend_label = f"{base_label} — aHR {hr:.2f} ({ci_l:.2f}-{ci_u:.2f})"

    ax_b.step(
        surv_plot.index,
        surv_plot["surv"],
        where="post",
        color=color,
        linewidth=1.6,
        label=legend_label,
    )
    ax_b.fill_between(
        surv_plot.index,
        surv_plot["lower"],
        surv_plot["upper"],
        step="post",
        color=color,
        alpha=0.22,
    )

    idx_60 = surv_df.index[surv_df.index <= 60][-1]
    ax_b.plot(60, surv_df.loc[idx_60, "surv"], marker="o", markersize=6, color=color, zorder=5)

ax_b.axvline(60, color="#5b9bd5", linestyle="--", linewidth=1.0, alpha=0.85, zorder=2)
ax_b.set_xlim(0, 109)
ax_b.set_xticks(np.arange(0, 109, 12))
ax_b.set_xlabel("Survival time [months]")
ax_b.set_title("B. Age-Adjusted OS (4-Groups, Ref: Old High-Grade)", loc="left", fontweight="bold")
ax_b.grid(True, linestyle="--", alpha=0.5)
ax_b.legend(loc="lower left", frameon=True, fontsize=8.5)

fig.suptitle(
    f"C61 OS 4-Groups: Unadjusted vs. Age-Adjusted, diagnosis year {ASSERTED_MIN}-{ASSERTED_MAX}, {sites}",
    fontsize=12,
    fontweight="bold",
    y=1.02,
)
plt.tight_layout()
plt.show()

# ==============================================================================
# 9. COX-REGRESSIONEN: HAUPTMODELL (MIT 'no_documented_m') & SEQUENZIELLE MODELLE
# ==============================================================================

gleason_order = [6, 7, 8, 9, 10]


def format_hr(cph_model, param_name):
    hr = np.exp(cph_model.params_[param_name])
    ci_l = np.exp(cph_model.confidence_intervals_.loc[param_name].iloc[0])
    ci_u = np.exp(cph_model.confidence_intervals_.loc[param_name].iloc[1])
    pval = cph_model.summary.loc[param_name, "p"]
    p_str = "<0.001" if pval < 0.001 else f"{pval:.3f}"
    return f"{hr:.2f} ({ci_l:.2f}–{ci_u:.2f}), p={p_str}"


# --- 9A. HAUPTMODELL (VOLLE KOHORTE N=14.932 MIT 'no_documented_m') + PH-ASSUMPTION ---
print("\n" + "=" * 80)
print("HAUPTMODELL 1: 2-GRUPPEN ADJUSTED (VOLLE KOHORTE MIT 'no_documented_m')")
print("=" * 80)

df_main_2g = df_km_met[
    [
        "survival_time_months",
        "event",
        "cohort_flag",
        "age_at_diagnosis",
        "asserted_year",
        "gleason_score",
        "m_tnm_clean",
    ]
].dropna().copy()

df_main_2g["gleason_score"] = pd.Categorical(
    df_main_2g["gleason_score"].astype(float).round().astype(int),
    categories=gleason_order,
    ordered=True,
)
df_main_2g_enc = pd.get_dummies(
    df_main_2g, columns=["gleason_score", "m_tnm_clean"], drop_first=True, dtype=int
)

cph_main_2g = CoxPHFitter()
cph_main_2g.fit(
    df_main_2g_enc,
    duration_col="survival_time_months",
    event_col="event",
    fit_options={"step_size": 0.2},
)
cph_main_2g.print_summary()

# Proportional-Hazards-Annahme prüfen (Schoenfeld-Residuen)
print("\n--- Proportional Hazards Check (Schoenfeld Residuals) ---")
cph_main_2g.check_assumptions(df_main_2g_enc, p_value_threshold=0.05, show_plots=False)

# Stratifiziertes Cox-Sensitivitätsmodell (wegen PH-Flag bei Kovariaten)
print("\n" + "=" * 80)
print("SENSITIVITÄTSMODELL ZUM HAUPTMODELL: STRATIFIED COX (GLEASON, M-STAGE, ERA)")
print("=" * 80)

df_strat = df_km_met[
    [
        "survival_time_months",
        "event",
        "cohort_flag",
        "age_at_diagnosis",
        "gleason_score",
        "m_tnm_clean",
        "year_bin",
    ]
].dropna().copy()

df_strat["gleason_score"] = df_strat["gleason_score"].astype(float).round().astype(int)
df_strat["year_bin"] = df_strat["year_bin"].astype(str)

cph_strat = CoxPHFitter()
cph_strat.fit(
    df_strat,
    duration_col="survival_time_months",
    event_col="event",
    strata=["gleason_score", "m_tnm_clean", "year_bin"],
    fit_options={"step_size": 0.2},
)
cph_strat.print_summary()

# Hauptmodell 2: 4-Gruppen (Volle Kohorte mit 'no_documented_m', Ref = Old High-Grade Control)
print("\n" + "=" * 80)
print("HAUPTMODELL 2: 4-GRUPPEN ADJUSTED (VOLLE KOHORTE MIT 'no_documented_m', REF = OLD HIGH-GRADE)")
print("=" * 80)

df_main_4g = df_km_met[
    [
        "survival_time_months",
        "event",
        "cohort_control_4_groups",
        "age_at_diagnosis",
        "asserted_year",
        "m_tnm_clean",
    ]
].dropna().copy()

df_main_4g["group_code"] = pd.Categorical(
    df_main_4g["cohort_control_4_groups"].map({k: v["code"] for k, v in group_meta.items()}),
    categories=ref_category_order,
    ordered=True,
)
df_main_4g_enc = pd.get_dummies(
    df_main_4g.drop(columns=["cohort_control_4_groups"]),
    columns=["group_code", "m_tnm_clean"],
    drop_first=True,
    dtype=int,
)

cph_main_4g = CoxPHFitter()
cph_main_4g.fit(
    df_main_4g_enc,
    duration_col="survival_time_months",
    event_col="event",
    fit_options={"step_size": 0.2},
)
cph_main_4g.print_summary()

# --- 9A-EXT. INTERACTION MODEL: AGE * GLEASON (FÜR SUPPLEMENTARY TABLE ST9c) ---
df_inter = df_main_2g_enc.copy()
for g in [7, 8, 9, 10]:
    df_inter[f"age_x_gleason_{g}"] = df_inter["age_at_diagnosis"] * df_inter[f"gleason_score_{g}"]

cph_inter = CoxPHFitter()
cph_inter.fit(
    df_inter,
    duration_col="survival_time_months",
    event_col="event",
    fit_options={"step_size": 0.2},
)
print("\n" + "=" * 80)
print("INTERACTION MODEL: AGE * GLEASON (VOLLE KOHORTE N=14.932)")
print("=" * 80)
cph_inter.print_summary()

# --- 9B. SEQUENZIELLE ADJUSTIERUNG: 2-GRUPPEN (COMPLETE-CASE ATTRITION) ---
staging_order = (
    df_completeness[df_completeness["variable"].isin(["m_tnm_doc", "t_tnm_doc", "n_tnm_doc"])]
    .sort_values("n_valid", ascending=False)["variable"]
    .tolist()
)
print("\nAutomatisch ermittelte Staging-Reihenfolge (absteigend nach Vollständigkeit):", staging_order)

steps_2g = [
    ("Step 0: Unadjusted (Cohort vs. Control)", []),
    ("Step 1: + Age at diagnosis", ["age_at_diagnosis"]),
    ("Step 2: + Diagnosis year", ["age_at_diagnosis", "asserted_year"]),
    ("Step 3: + Gleason score", ["age_at_diagnosis", "asserted_year", "gleason_score"]),
]
current_covs_2g = ["age_at_diagnosis", "asserted_year", "gleason_score"]
for idx, stg_col in enumerate(staging_order, start=4):
    current_covs_2g = current_covs_2g + [stg_col]
    steps_2g.append((f"Step {idx}: + {candidate_covariates[stg_col]}", current_covs_2g.copy()))

seq_results_2g = []
prev_n = len(df_km_met)

for step_name, covs in steps_2g:
    use_cols = ["survival_time_months", "event", "cohort_flag"] + covs
    df_step = df_km_met[use_cols].dropna().copy()

    cat_to_encode = []
    if "gleason_score" in covs:
        df_step["gleason_score"] = pd.Categorical(
            df_step["gleason_score"].astype(float).round().astype(int),
            categories=gleason_order,
            ordered=True,
        )
        cat_to_encode.append("gleason_score")

    for c in covs:
        if c in ["m_tnm_doc", "t_tnm_doc", "n_tnm_doc"]:
            cat_to_encode.append(c)

    df_step_enc = pd.get_dummies(df_step, columns=cat_to_encode, drop_first=True, dtype=int)

    zero_var_cols = [
        c for c in df_step_enc.columns
        if c not in ["survival_time_months", "event"] and df_step_enc[c].nunique() <= 1
    ]
    if zero_var_cols:
        df_step_enc = df_step_enc.drop(columns=zero_var_cols)

    try:
        cph_step = CoxPHFitter()
        cph_step.fit(
            df_step_enc,
            duration_col="survival_time_months",
            event_col="event",
            fit_options={"step_size": 0.2},
        )
    except Exception:
        cph_step = CoxPHFitter(penalizer=1e-4)
        cph_step.fit(
            df_step_enc,
            duration_col="survival_time_months",
            event_col="event",
            fit_options={"step_size": 0.1},
        )

    n_curr = len(df_step_enc)
    seq_results_2g.append(
        {
            "Model": step_name,
            "Complete Cases (N)": n_curr,
            "Excluded vs. prev (ΔN)": prev_n - n_curr,
            "% of KM cohort": round(n_curr / n_total_km * 100, 1),
            "Events": int(df_step_enc["event"].sum()),
            "Cohort vs. Control HR (95% CI)": format_hr(cph_step, "cohort_flag"),
        }
    )
    prev_n = n_curr

df_seq_2g = pd.DataFrame(seq_results_2g)
print("\n" + "=" * 80)
print("SEQUENZIELLE ADJUSTIERUNG: 2-GRUPPEN COHORT VS. CONTROL (COMPLETE-CASE ATTRITION)")
print("=" * 80)
print(df_seq_2g.to_string(index=False))


# --- 9C. SEQUENZIELLE ADJUSTIERUNG: 4-GRUPPEN (REF = OLD HIGH-GRADE CONTROL) ---
steps_4g = [
    ("Step 0: Unadjusted (4-Groups)", []),
    ("Step 1: + Age at diagnosis", ["age_at_diagnosis"]),
    ("Step 2: + Diagnosis year", ["age_at_diagnosis", "asserted_year"]),
]
current_covs_4g = ["age_at_diagnosis", "asserted_year"]
for idx, stg_col in enumerate(staging_order, start=3):
    current_covs_4g = current_covs_4g + [stg_col]
    steps_4g.append((f"Step {idx}: + {candidate_covariates[stg_col]}", current_covs_4g.copy()))

seq_results_4g = []
prev_n = len(df_km_met)

for step_name, covs in steps_4g:
    use_cols = ["survival_time_months", "event", "cohort_control_4_groups"] + covs
    df_step = df_km_met[use_cols].dropna().copy()

    df_step["group_code"] = pd.Categorical(
        df_step["cohort_control_4_groups"].map({k: v["code"] for k, v in group_meta.items()}),
        categories=ref_category_order,
        ordered=True,
    )
    cat_to_encode = ["group_code"] + [c for c in covs if c in ["m_tnm_doc", "t_tnm_doc", "n_tnm_doc"]]
    df_step_enc = pd.get_dummies(
        df_step.drop(columns=["cohort_control_4_groups"]),
        columns=cat_to_encode,
        drop_first=True,
        dtype=int,
    )

    cph_step = CoxPHFitter()
    cph_step.fit(
        df_step_enc,
        duration_col="survival_time_months",
        event_col="event",
        fit_options={"step_size": 0.2},
    )

    n_curr = len(df_step_enc)
    seq_results_4g.append(
        {
            "Model": step_name,
            "Complete Cases (N)": n_curr,
            "Excluded vs. prev (ΔN)": prev_n - n_curr,
            "% of KM cohort": round(n_curr / n_total_km * 100, 1),
            "Events": int(df_step_enc["event"].sum()),
            "Young High-Grade (Cohort)": format_hr(cph_step, "group_code_young_high_grade_cohort"),
            "Young Low-Grade (Control)": format_hr(cph_step, "group_code_young_low_grade_control"),
            "Old High-Grade (Control)": "1.00 (Ref)",
            "Old Low-Grade (Control)": format_hr(cph_step, "group_code_old_low_grade_control"),
        }
    )
    prev_n = n_curr

df_seq_4g = pd.DataFrame(seq_results_4g)
print("\n" + "=" * 80)
print("SEQUENZIELLE ADJUSTIERUNG: 4-GRUPPEN (COMPLETE-CASE ATTRITION, REF = OLD HIGH-GRADE)")
print("=" * 80)
print(df_seq_4g.to_string(index=False))

# Tabellen für Paper / Supplement exportieren
df_completeness.to_csv("table_covariate_completeness.csv", index=False)
df_seq_2g.to_csv("table_sequential_cox_2groups.csv", index=False)
df_seq_4g.to_csv("table_sequential_cox_4groups.csv", index=False)


# ==============================================================================
# 9D. VOLLSTÄNDIG ADJUSTIERTER 4-GRUPPEN-PLOT (OHNE AT-RISK-TABELLE)
# ==============================================================================

fig, ax = plt.subplots(figsize=(9.0, 6.0))
total_n = len(df_main_4g)
dummy_cols = [c for c in cph_main_4g.params_.index if c.startswith("group_code_")]

for grp_id in [1, 2, 3, 4]:
    meta = group_meta[grp_id]
    grp_code = meta["code"]
    color = meta["color"]

    sub_df = df_main_4g[df_main_4g["cohort_control_4_groups"] == grp_id]
    n_grp = len(sub_df)
    pct_grp = (n_grp / total_n) * 100
    base_label = f"{meta['label']} n={n_grp} ({pct_grp:.1f}%)"

    # Marginale (G-Computation) Überlebenskurve aus Hauptmodell 2 (Alter + Jahr + M-Stage)
    target_col = None if grp_id == REF_GRP_ID else f"group_code_{grp_code}"
    surv_df = compute_marginal_survival_with_ci(cph_main_4g, df_main_4g_enc, target_col, dummy_cols)
    surv_plot = surv_df[surv_df.index <= 109].copy()
    if surv_plot.index[-1] < 109:
        last_row = surv_plot.iloc[[-1]].copy()
        last_row.index = [109.0]
        surv_plot = pd.concat([surv_plot, last_row])

    if grp_id == REF_GRP_ID:
        legend_label = f"{base_label} (Ref, aHR 1.00)"
    else:
        hr = np.exp(cph_main_4g.params_[target_col])
        ci_l = np.exp(cph_main_4g.confidence_intervals_.loc[target_col].iloc[0])
        ci_u = np.exp(cph_main_4g.confidence_intervals_.loc[target_col].iloc[1])
        legend_label = f"{base_label} — aHR {hr:.2f} ({ci_l:.2f}-{ci_u:.2f})"

    ax.step(surv_plot.index, surv_plot["surv"], where="post", color=color, linewidth=1.6, label=legend_label)
    ax.fill_between(surv_plot.index, surv_plot["lower"], surv_plot["upper"], step="post", color=color, alpha=0.22)

    idx_60 = surv_df.index[surv_df.index <= 60][-1]
    ax.plot(60, surv_df.loc[idx_60, "surv"], marker="o", markersize=6, color=color, zorder=5)

ax.axvline(60, color="#5b9bd5", linestyle="--", linewidth=1.0, alpha=0.85, zorder=2)
ax.set_xlim(0, 109)
ax.set_ylim(0.0, 1.03)
ax.set_xticks(np.arange(0, 109, 12))
ax.set_yticks(np.arange(0.0, 1.01, 0.2))
ax.set_xlabel("Survival time [months]")
ax.set_ylabel("Multivariable-adjusted survival probability")
ax.set_title(
    f"C61 Adjusted OS 4-Groups (Age, Year, M-Stage), diagnosis year {ASSERTED_MIN}-{ASSERTED_MAX}, {sites}"
)
ax.grid(True, linestyle="--", alpha=0.5)
ax.legend(loc="lower left", frameon=True, fontsize=8.5)
plt.tight_layout()
plt.show()


# ==============================================================================
# FIGURE 6: PANEL A (AGE-ADJUSTED) & PANEL B (AGE + YEAR + M-STAGE ADJUSTED)
# ==============================================================================

# --- Modell A: Nur kontinuierliches Alter bei Diagnose ---
df_4g_age = (
    df_km_met[
        ["survival_time_months", "event", "cohort_control_4_groups", "age_at_diagnosis"]
    ]
    .dropna()
    .copy()
)
df_4g_age["group_code"] = pd.Categorical(
    df_4g_age["cohort_control_4_groups"].map({k: v["code"] for k, v in group_meta.items()}),
    categories=ref_category_order,
    ordered=True,
)
df_4g_age_enc = pd.get_dummies(
    df_4g_age[["survival_time_months", "event", "age_at_diagnosis", "group_code"]],
    columns=["group_code"],
    drop_first=True,
    dtype=int,
)
cph_4g_age = CoxPHFitter()
cph_4g_age.fit(df_4g_age_enc, duration_col="survival_time_months", event_col="event")

# --- Modell B: Alter + Diagnosejahr + M-Stage (inkl. no_documented_m) ---
df_4g_adj = (
    df_km_met[
        [
            "survival_time_months",
            "event",
            "cohort_control_4_groups",
            "age_at_diagnosis",
            "asserted_year",
            "m_tnm_clean",
        ]
    ]
    .dropna()
    .copy()
)
df_4g_adj["group_code"] = pd.Categorical(
    df_4g_adj["cohort_control_4_groups"].map({k: v["code"] for k, v in group_meta.items()}),
    categories=ref_category_order,
    ordered=True,
)
df_4g_adj_enc = pd.get_dummies(
    df_4g_adj.drop(columns=["cohort_control_4_groups"]),
    columns=["group_code", "m_tnm_clean"],
    drop_first=True,
    dtype=int,
)
cph_4g_adj = CoxPHFitter()
cph_4g_adj.fit(
    df_4g_adj_enc,
    duration_col="survival_time_months",
    event_col="event",
    fit_options={"step_size": 0.2},
)


def plot_marginal_4g_panel(ax, cph_model, df_encoded, df_raw_groups, title_text, show_ylabel=False):
    total_n_panel = len(df_raw_groups)
    dummy_cols = [c for c in cph_model.params_.index if c.startswith("group_code_")]

    for grp_id in [1, 2, 3, 4]:
        meta = group_meta[grp_id]
        grp_code = meta["code"]
        color = meta["color"]

        n_grp = (df_raw_groups["cohort_control_4_groups"] == grp_id).sum()
        pct_grp = (n_grp / total_n_panel) * 100
        base_label = f"{meta['label']} n={n_grp} ({pct_grp:.1f}%)"

        target_col = None if grp_id == REF_GRP_ID else f"group_code_{grp_code}"
        surv_df = compute_marginal_survival_with_ci(
            cph_model, df_encoded, target_col, dummy_cols
        )

        surv_plot = surv_df[surv_df.index <= 109].copy()
        if len(surv_plot) == 0 or surv_plot.index[0] > 0:
            zero_row = pd.DataFrame({"surv": [1.0], "lower": [1.0], "upper": [1.0]}, index=[0.0])
            surv_plot = pd.concat([zero_row, surv_plot])
        if surv_plot.index[-1] < 109:
            last_row = surv_plot.iloc[[-1]].copy()
            last_row.index = [109.0]
            surv_plot = pd.concat([surv_plot, last_row])

        if grp_id == REF_GRP_ID:
            legend_label = f"{base_label} (Ref, HR 1.00)"
        else:
            hr = np.exp(cph_model.params_[target_col])
            ci_l = np.exp(cph_model.confidence_intervals_.loc[target_col].iloc[0])
            ci_u = np.exp(cph_model.confidence_intervals_.loc[target_col].iloc[1])
            legend_label = f"{base_label} — aHR {hr:.2f} ({ci_l:.2f}-{ci_u:.2f})"

        ax.step(
            surv_plot.index,
            surv_plot["surv"],
            where="post",
            color=color,
            linewidth=1.6,
            label=legend_label,
        )
        ax.fill_between(
            surv_plot.index,
            surv_plot["lower"],
            surv_plot["upper"],
            step="post",
            color=color,
            alpha=0.22,
        )

        idx_60 = surv_df.index[surv_df.index <= 60]
        y_60 = surv_df.loc[idx_60[-1], "surv"] if len(idx_60) > 0 else 1.0
        ax.plot(60, y_60, marker="o", markersize=6, color=color, zorder=5)

    ax.axvline(60, color="#5b9bd5", linestyle="--", linewidth=1.0, alpha=0.85, zorder=2)
    ax.set_xlim(0, 109)
    ax.set_ylim(0.0, 1.03)
    ax.set_xticks(np.arange(0, 109, 12))
    ax.set_yticks(np.arange(0.0, 1.01, 0.2))
    ax.set_xlabel("Survival time [months]")
    if show_ylabel:
        ax.set_ylabel("Adjusted survival probability")
    ax.set_title(title_text, loc="left", fontweight="bold", fontsize=10.5)
    ax.grid(True, linestyle="--", alpha=0.5)
    ax.legend(loc="lower left", frameon=True, fontsize=8.2)


fig, (ax_a, ax_b) = plt.subplots(1, 2, figsize=(17.5, 6.2), sharey=True)

plot_marginal_4g_panel(
    ax=ax_a,
    cph_model=cph_4g_age,
    df_encoded=df_4g_age_enc,
    df_raw_groups=df_4g_age,
    title_text="A. Age-Adjusted OS (Age at Diagnosis)",
    show_ylabel=True,
)

plot_marginal_4g_panel(
    ax=ax_b,
    cph_model=cph_4g_adj,
    df_encoded=df_4g_adj_enc,
    df_raw_groups=df_4g_adj,
    title_text="B. Fully Adjusted OS (Age, Diagnosis Year, M-Stage)",
    show_ylabel=False,
)

fig.suptitle(
    f"C61 Marginal OS 4-Groups (Ref: Old High-Grade), {ASSERTED_MIN}-{ASSERTED_MAX}, {sites}",
    fontsize=12,
    fontweight="bold",
    y=1.02,
)
plt.tight_layout()
plt.savefig("figure6_marginal_os_4groups_ab.png", dpi=300, bbox_inches="tight")
plt.show()
