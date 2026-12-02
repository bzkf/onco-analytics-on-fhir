import sys
from pathlib import Path

import numpy as np
import pandas as pd
from lifelines import KaplanMeierFitter

from analytics_on_fhir.analysis.utils.load_multisite_parquets import (
    build_all_obds_paths,
    load_multisite_parquets_from_paths,
)
from analytics_on_fhir.analysis.utils.survival_utils import (
    extend_followup_times,
    finalize_km_cohort,
    km_lifeline,
    load_and_clean_base_data,
    median_iqr,
    plot_survival_cohort,
    process_survival_events,
)

# 1. KONFIGURATION
report = {}
sites = "UKER, TUM, UKA, LMU, UKR, UKW"
ASSERTED_MIN, ASSERTED_MAX = 2017, 2026
EXTEND_FOLLOWUP = True

BASE_DIR = Path(
    "/home/coder/git/onco-analytics-on-fhir/analytics_on_fhir/analysis/all_obds_patients_analysis/all_obds_data_allsites"
)

# Top 20 Entitäten-Liste
target_entities = [
    "C61",
    "C50",
    "C43",
    "C18-C21",
    "C33-C34",
    "C00-C14",
    "C82-C88",
    "C25",
    "C70-C72",
    "C73",
    "C64",
    "C91-C95",
    "C67",
    "C22",
    "C16",
    "C90",
    "C49",
    "C15",
    "C32",
    "C54-C55",
]

data_config = {
    "obds": {"file": "df_all_obds_clean_deidentified.parquet", "subdir": "parquet"},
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
}

# 2. LADEN & BASIS-FILTERUNG
paths = build_all_obds_paths(base_dir=BASE_DIR, config=data_config, sites=sites)
dfs = {key: load_multisite_parquets_from_paths(paths[key]) for key in data_config.keys()}

# Spezifische All-OBDS Kohorten-Filter
df_obds = dfs["obds"]
df_obds = df_obds[~df_obds["icd10_code"].str.startswith(("C44", "D"), na=False)]
df_obds = df_obds[df_obds["age_at_diagnosis"] >= 18]

df_obds_clean, df_obds_first_tumor = load_and_clean_base_data(
    df_obds=df_obds,
    asserted_min=ASSERTED_MIN,
    asserted_max=ASSERTED_MAX,
    target_entities=target_entities,
)

report[
    f"Initial records from 20 most prevalent tumor entities \n(diagnosis year ≥ {ASSERTED_MIN})"
] = df_obds_clean.shape[0]
report["Patients after first-tumor selection"] = df_obds_first_tumor.shape[0]

# 3. VITALSTATUS & JOIN
df_vital_latest, df_join = process_survival_events(
    df_first_tumor=df_obds_first_tumor, df_vital=dfs["vitalstatus"]
)

report["Vital status records"] = dfs["vitalstatus"].shape[0]
report["Latest vital status records"] = df_vital_latest.shape[0]
report["Patients after join with follow-up data"] = df_join.shape[0]

# 4. FOLLOW-UP EXTENSION (All-OBDS Modus)
if EXTEND_FOLLOWUP:
    ext_config = {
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

    paths_ext = build_all_obds_paths(base_dir=BASE_DIR, config=ext_config, sites=sites)

    dfs_ext = {key: load_multisite_parquets_from_paths(paths_ext[key]) for key in ext_config}

    df_join, ext_records_count = extend_followup_times(
        df_join=df_join,
        extension_dfs=dfs_ext,
        extension_config=ext_config,
        df_tnm_m=dfs["tnm_m"],
    )

    report[
        "Latest other records (progressions,\nTNM, UICC, therapies, metastasis, other classification)"
    ] = ext_records_count


# 5. FINALE KAPLAN-MEIER KOHORTE FILTERN
df_km, exclusion_counts = finalize_km_cohort(df_join)
report.update(exclusion_counts)

report["Deceased patients (event=1)"] = df_km["event"].sum()
report["Censored patients (event=0) with follow-up information"] = (df_km["event"] == 0).sum()

# 6. SUMMARY & FLOWCHART
summary = pd.DataFrame.from_dict(report, orient="index", columns=["count"])
summary["pct"] = summary["count"] / report["Patients after join with follow-up data"] * 100
print(summary)

LEFT_STEPS = [
    f"Initial records from 20 most prevalent tumor entities \n(diagnosis year ≥ {ASSERTED_MIN})",
    "Patients after first-tumor selection",
]
RIGHT_STEPS = [
    "Latest vital status records",
    "Latest other records (progressions,\nTNM, UICC, therapies, metastasis, other classification)",
]
CENTER_STEPS = [
    "Patients after join with follow-up data",
    "Excluded: unknown event status",
    "Excluded: missing survival time",
    "Excluded: survival time >100 years",
    "Excluded: negative survival time",
    "Excluded: discordant mortality records \n(vital_status code = L after is_deceased=True)",
    "Kaplan-Meier eligible cohort",
]

plot_survival_cohort(
    summary,
    # title=f"Top-20 Survival Cohort: {sites} - diagnoses ≥ {ASSERTED_MIN}",
    left_steps=LEFT_STEPS,
    right_steps=RIGHT_STEPS,
    center_steps=CENTER_STEPS,
    cohort_control=False,
)

# GENDER STATISTICS
print("\n--- Gender Distribution in Final Cohort ---")
gender_counts = df_km["gender"].fillna("missing").value_counts(dropna=False)
print(gender_counts)

gender_pct = (
    df_km["gender"].fillna("missing").value_counts(dropna=False, normalize=True) * 100
).round(1)
gender_stats = pd.DataFrame({"Count": gender_counts, "Percent %": gender_pct})
print(gender_stats)

# 7. FOLLOW-UP STATISTIKEN (MEDIAN IQR)
followup_stats = {
    "all_patients": median_iqr(df_km["survival_time_months"]),
    "censored": median_iqr(df_km.loc[df_km["event"] == 0, "followup_time"]),
    "deceased": median_iqr(df_km.loc[df_km["event"] == 1, "death_time"]),
}

followup_table = pd.DataFrame(
    [
        {
            "group": name,
            "n": s["n"],
            "median_months": round(s["median"], 1),
            "median (IQR)": (f"{s['median']:.1f} ({s['q1']:.1f}–{s['q3']:.1f})"),
        }
        for name, s in followup_stats.items()
    ]
)

followup_table["group"] = pd.Categorical(
    followup_table["group"],
    categories=["all_patients", "censored", "deceased"],
    ordered=True,
)
followup_table = followup_table.sort_values("group")
print("\n--- Follow-up Statistics ---")
print(followup_table)


# 8. KAPLAN-MEIER PLOTS
# Gender 10y lim
km_lifeline(
    data=df_km,
    event_col="event",
    time_col="survival_time_months",
    cat_col="gender",
    cat_names=[("male", "Male"), ("female", "Female")],
    # title=f"10-year Survival by Gender, diagnoses ≥ {ASSERTED_MIN}, {sites}",
    stat=True,
    show_stat=True,
    xlim=(0, 121),
    use_midline_decimal=True,
)
# Gender no lim
km_lifeline(
    data=df_km,
    event_col="event",
    time_col="survival_time_months",
    cat_col="gender",
    cat_names=[("male", "Male"), ("female", "Female")],
    # title=f"Overall Survival by Gender, diagnoses ≥ {ASSERTED_MIN}, {sites}",
    stat=True,
    show_stat=True,
    xlim=(0, 401),
    use_midline_decimal=True,
    x_axis_tix=50,
)

# Divide 20 Entities in 10 best prognosis and 10 worst prognosis
# calculate 5y survival for sorting
# Alle Top 20 Entitäten ermitteln
top20_entities = df_km["entity_or_parent"].value_counts().head(20).index.tolist()

# 5-Jahres-Überleben (60 Monate) für jede Entität berechnen, um sie zu sortieren
entity_survival_rates = {}
kmf_sort = KaplanMeierFitter()

for entity in top20_entities:
    mask = df_km["entity_or_parent"] == entity
    T = df_km.loc[mask, "survival_time_months"]
    E = df_km.loc[mask, "event"]

    kmf_sort.fit(T, event_observed=E)
    # Überlebenswahrscheinlichkeit bei exakt 60 Monaten (5 Jahre) abrufen
    surv_at_60 = kmf_sort.predict(60)
    entity_survival_rates[entity] = surv_at_60

# Entitäten absteigend nach 5-Jahres-Überleben sortieren (Beste zuerst)
sorted_entities = sorted(
    entity_survival_rates.keys(), key=lambda x: entity_survival_rates[x], reverse=True
)

# in "Best 10" und "Worst 10" splitten
best_10_entities = sorted_entities[:10]
worst_10_entities = sorted_entities[10:]

print("Best 10 Prognosis Entities (sorted):", best_10_entities)
print("Worst 10 Prognosis Entities (sorted):", worst_10_entities)


# PLOT 1: BEST 10 SURVIVORS
cat_names_best = [(entity, entity) for entity in best_10_entities]

km_lifeline(
    data=df_km[df_km["entity_or_parent"].isin(best_10_entities)],
    event_col="event",
    time_col="survival_time_months",
    cat_col="entity_or_parent",
    cat_names=cat_names_best,
    # title=f"10-year Survival by 10 Best Prognosis Entities, diagnoses ≥ {ASSERTED_MIN}, {sites}",
    stat=True,
    show_stat=False,
    fig_size=(12, 8),
    xlim=(0, 121),
    use_midline_decimal=True,
)

km_lifeline(
    data=df_km[df_km["entity_or_parent"].isin(best_10_entities)],
    event_col="event",
    time_col="survival_time_months",
    cat_col="entity_or_parent",
    cat_names=cat_names_best,
    # title=f"Overall Survival by 10 Best Prognosis Entities, diagnoses ≥ {ASSERTED_MIN}, {sites}",
    stat=True,
    show_stat=False,
    fig_size=(12, 8),
    xlim=(0, 401),
    use_midline_decimal=True,
    x_axis_tix=50,
)


# PLOT 2: WORST 10 SURVIVORS
cat_names_worst = [(entity, entity) for entity in worst_10_entities]

km_lifeline(
    data=df_km[df_km["entity_or_parent"].isin(worst_10_entities)],
    event_col="event",
    time_col="survival_time_months",
    cat_col="entity_or_parent",
    cat_names=cat_names_worst,
    # title=f"10-year Survival by 10 Worst Prognosis Entities, diagnoses ≥ {ASSERTED_MIN}, {sites}",
    stat=True,
    show_stat=False,
    fig_size=(12, 8),
    xlim=(0, 121),
    use_midline_decimal=True,
)

km_lifeline(
    data=df_km[df_km["entity_or_parent"].isin(worst_10_entities)],
    event_col="event",
    time_col="survival_time_months",
    cat_col="entity_or_parent",
    cat_names=cat_names_worst,
    # title=f"Overall Survival by 10 Worst Prognosis Entities, diagnoses ≥ {ASSERTED_MIN}, {sites}",
    stat=True,
    show_stat=False,
    fig_size=(12, 8),
    xlim=(0, 401),
    use_midline_decimal=True,
    x_axis_tix=50,
)


# 9. SURVIVAL NACH METASTASIERUNG (TNM-M)
df_tnm_m = dfs["tnm_m"].copy()
df_tnm_m["m_tnm_clean"] = df_tnm_m["m_tnm"].astype("string").str.strip()
df_tnm_m = df_tnm_m[df_tnm_m["asserted_year"] >= ASSERTED_MIN]

# MX rausfiltern
target_m_stages = sorted(
    df_tnm_m.loc[
        df_tnm_m["m_tnm_clean"].notna() & (df_tnm_m["m_tnm_clean"] != "MX"), "m_tnm_clean"
    ].unique()
)
df_tnm_m = df_tnm_m[df_tnm_m["m_tnm_clean"].isin(target_m_stages)].copy()

# EIN M-stage pro Patient (0–3 Monate nach Diagnose)
df_tnm_unique = (
    df_tnm_m[
        (df_tnm_m["months_between_asserted_m_tnm_date"] >= 0)
        & (df_tnm_m["months_between_asserted_m_tnm_date"] <= 3)
    ]
    .sort_values("m_tnm_clean", ascending=False)
    .groupby("condition_id_hash")
    .first()
    .reset_index()
)

# Inner Join mit KM-Daten - fehlende M Stages sind hier also nicht dabei!
df_km_tnm = df_km.merge(
    df_tnm_unique[["condition_id_hash", "m_tnm_clean"]], on="condition_id_hash", how="inner"
)

# Group TNM M values to 3 digits (M0, M1)
df_km_tnm["m_tnm_grouped"] = df_km_tnm["m_tnm_clean"].str[:3]
priority = ["M0", "M1", "M1a", "M1b", "M1c", "M1d"]
available = df_km_tnm["m_tnm_grouped"].dropna().unique()
cat_names_m = [(x, x) for x in priority if x in available]

km_lifeline(
    data=df_km_tnm,
    event_col="event",
    time_col="survival_time_months",
    cat_col="m_tnm_grouped",
    cat_names=cat_names_m,
    # title=f"10y by Metastasis Stage (TNM-M) up to 3 months, diagnoses ≥ {ASSERTED_MIN}, {sites}",
    stat=True,
    show_stat=True,
    xlim=(0, 121),
    legend_loc="upper right",
    use_midline_decimal=True,
)

km_lifeline(
    data=df_km_tnm,
    event_col="event",
    time_col="survival_time_months",
    cat_col="m_tnm_grouped",
    cat_names=cat_names_m,
    # title=f"OS by Metastasis Stage (TNM-M) up to 3 months, diagnoses ≥ {ASSERTED_MIN}, {sites}",
    stat=True,
    show_stat=True,
    xlim=(0, 401),
    use_midline_decimal=True,
    x_axis_tix=50,
)

# experimental
# hard coded - improve later
import numpy as np
import pandas as pd
from scipy.stats import spearmanr, wilcoxon

# SENSITIVITY ANALYSIS: STRICT VS EXPANDED
print("\n" + "=" * 50)
print("STATISTICAL COMPARISON: STRICT VS EXPANDED (5y-OS)")
print("=" * 50)

entities = [
    "C73",
    "C61",
    "C50",
    "C43",
    "C90",
    "C82-C88",
    "C54-C55",
    "C64",
    "C32",
    "C49",
    "C00-C14",
    "C18-C21",
    "C91-C95",
    "C67",
    "C16",
    "C70-C72",
    "C22",
    "C33-C34",
    "C15",
    "C25",
]

expanded_5y = [
    93.0,
    84.2,
    82.3,
    79.5,
    73.4,
    67.0,
    65.3,
    64.2,
    64.2,
    61.4,
    59.5,
    55.3,
    49.9,
    48.1,
    39.0,
    38.6,
    32.5,
    29.7,
    27.9,
    25.7,
]

strict_5y = [
    92.6,
    83.5,
    82.3,
    79.2,
    73.0,
    66.2,
    65.2,
    63.7,
    63.6,
    60.3,
    58.3,
    54.3,
    49.5,
    47.0,
    38.7,
    37.1,
    32.3,
    29.0,
    26.7,
    25.2,
]

df_sens = pd.DataFrame({"Entity": entities, "Expanded": expanded_5y, "Strict": strict_5y})

df_sens["Diff"] = df_sens["Expanded"] - df_sens["Strict"]
mean_diff = df_sens["Diff"].mean()
print(f"Mean absolute difference in 5y-OS: {mean_diff:.2f} percentage points")

# reihenfolge gleich?
rho, p_rho = spearmanr(df_sens["Expanded"], df_sens["Strict"])
print(f"Spearman Rho Correlation: {rho:.4f} (p-value: {p_rho})")

# Paartest für systematische Unterschiede
stat_w, p_w = wilcoxon(df_sens["Expanded"], df_sens["Strict"])
print(f"Wilcoxon signed-rank test p-value: {p_w:.6f}")

if p_w < 0.05:
    print("-> Result: There is a small but statistically systematic shift.")
else:
    print("-> Result: No statistically systematic shift detected.")
