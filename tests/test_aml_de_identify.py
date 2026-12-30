"""AMLStudy.de_identify must not export identifiers, letter text or unshifted dates."""

import zipfile
from types import SimpleNamespace

import pandas as pd
import pytest

from analytics_on_fhir import aml as aml_module
from analytics_on_fhir.aml import AMLStudy

MRN = "1234567890"
DATE = "2024-03-04"
SOURCE_FILE = f"{MRN}_7654321_{DATE}-08-31-00.yaml"
QUOTE = "Herr Mustermann, Befund vom 04.03.2024"

OBSERVATION = "observation_id observation_patient_reference patient_mrn patient_id"
CONDITION = (
    "condition_id condition_patient_reference patient_mrn patient_id "
    "diagnosis_recordedDate diagnosis_onsetDateTime diagnosis_assertedDateTime"
)
# file name: (separator, columns)
INPUTS = {
    "aml_all_patients": (
        ",",
        "condition_id condition_patient_reference patient_mrn birth_date "
        "diagnosis_onsetDateTime diagnosis_recordedDate deceased_dateTime",
    ),
    "aml_all_conditions": (",", "condition_id all_condition_patient_reference patient_mrn"),
    "aml_all_encounters": (",", "encounter_id encounter_patient_reference patient_mrn"),
    "aml_all_med_reqs_stats_admins": (",", "id patient_reference patient_mrn medication_reference"),
    "aml_all_meds": (",", "medication_id"),
    "aml_all_procedures": (",", "procedure_id procedure_patient_reference patient_mrn timestamp"),
    "aml_all_labs": (",", "observation_id observation_patient_reference patient_mrn lab_dateTime"),
    "df_obds_weitere_klassifikationen": (
        ";",
        f"{OBSERVATION} observation_condition_reference effective_dateTime",
    ),
    "df_obds_ecog_statuses": (";", f"{OBSERVATION} effective_dateTime"),
    "df_obds_progressions": (
        ";",
        f"{OBSERVATION} observation_condition_reference effective_dateTime",
    ),
    "df_obds_genetic_variant": (
        ";",
        f"{OBSERVATION} observation_condition_reference effective_dateTime",
    ),
    "df_obds_conditions": (";", CONDITION),
    "df_obds_all_conditions": (";", CONDITION),
    "df_obds_systemtherapien": (
        ";",
        "medication_statement_id patient_reference condition_id patient_mrn patient_id "
        "medication_start_date",
    ),
    "df_obds_procedures": (
        ";",
        "procedure_id procedure_patient_reference procedure_condition_reference patient_mrn "
        "patient_id performed_period_start performed_period_end",
    ),
}

LETTER = {
    "patient_mrn": MRN,
    "account_id": "7654321",
    "document_date": f"{DATE} 08:31:00",
    "letter_status": "final",
    "template_name": "M5 Arztbrief",
    "source_type": "xml",
    "source_file": SOURCE_FILE,
    "date": DATE,
    "evidence_text": QUOTE,
    "some_future_column": QUOTE,
}
LETTER_COLUMNS = {"patient_mrn", "document_date", "letter_status", "template_name", "source_type"}


@pytest.fixture
def exported(tmp_path, monkeypatch):
    """Runs de_identify and returns the files of the resulting zip as {name: content}."""
    monkeypatch.setattr(aml_module, "write_export_metadata", lambda *_: None)

    output_dir = tmp_path / "output"
    output_dir.mkdir()
    for name, (sep, columns) in INPUTS.items():
        row = {
            column: DATE
            if any(part in column.lower() for part in ("date", "period", "timestamp"))
            else MRN
            if column == "patient_mrn"
            else f"id-{MRN}"
            for column in columns.split()
        }
        pd.DataFrame([row]).to_csv(output_dir / f"{name}.csv", sep=sep, index=False)

    def write(name, row, sep=","):
        path = tmp_path / name
        pd.DataFrame([row]).to_csv(path, sep=sep, index=False)
        return str(path)

    study = object.__new__(AMLStudy)  # __init__ needs a FHIR server
    study.output_dir = str(output_dir)
    study.settings = SimpleNamespace(
        location="TEST",
        aml=SimpleNamespace(
            crypto_hash_key="k" * 32,  # results in a day shift other than 0
            csv_input_file="",
            csv_patient_column="KIS-Patienten-ID",
            gene_karyotype_eln_csv_sep=",",
            genes_file=write(
                "genes.csv", LETTER | {"gene": "FLT3", "mutated": True, "variant_detail": "ITD"}
            ),
            karyotypes_file=write(
                "karyotypes.csv", LETTER | {"raw_text": "46,XX[20]", "classification": "normal"}
            ),
            eln_risk_file=write(
                "eln.csv",
                LETTER
                | {"raw_text": QUOTE, "risk_category": "adverse", "classification_version": 2022},
            ),
            extra_medication_file=write(
                "sap.csv",
                {
                    "patient_mrn": MRN,
                    "REZEPT_ID": "1",
                    "REZEPT_DATUM": DATE,
                    "AUFNAHME_DATUM": DATE,
                    "ENTLASS_DATUM": DATE,
                },
                sep=";",
            ),
        ),
    )
    study.de_identify()

    (zip_path,) = output_dir.glob("*.zip")
    with zipfile.ZipFile(zip_path) as zipf:
        return {name.split("/")[-1]: zipf.read(name).decode() for name in zipf.namelist()}


def _columns(content):
    return set(content.splitlines()[0].split(","))


def test_no_identifiers_quotes_or_original_dates_are_exported(exported):
    for name, content in exported.items():
        for secret in (MRN, "7654321", SOURCE_FILE, "Mustermann", "04.03.2024", DATE):
            assert secret not in content, f"{secret} found in {name}"


def test_llm_extraction_files_only_contain_allowed_columns(exported):
    assert _columns(exported["aml_genes.csv"]) == LETTER_COLUMNS | {
        "gene",
        "date",
        "mutated",
        "variant_detail",
    }
    assert _columns(exported["aml_karyotypes.csv"]) == LETTER_COLUMNS | {
        "raw_text",
        "date",
        "classification",
    }
    assert _columns(exported["aml_eln_risk.csv"]) == LETTER_COLUMNS | {
        "date",
        "risk_category",
        "classification_version",
    }


def test_sap_dates_are_all_shifted_by_the_same_offset(exported):
    header, row = exported["aml_sap_medication.csv"].splitlines()
    values = dict(zip(header.split(","), row.split(","), strict=True))
    assert values["ENTLASS_DATUM"] == values["REZEPT_DATUM"] == values["AUFNAHME_DATUM"]
    assert values["ENTLASS_DATUM"] not in ("", DATE)
