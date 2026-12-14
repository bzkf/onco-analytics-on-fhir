import csv
import datetime
import hashlib
import hmac
import json
import os
import re
import secrets
import shutil
import zipfile
from decimal import Decimal
from pathlib import Path

import numpy as np
import pandas as pd
from fhir_constants import FHIR_SYSTEM_LOINC, FHIR_SYSTEMS_CONDITION_ASSERTED_DATE
from loguru import logger
from pathling.datasource import DataSource
from pyspark.sql import Column
from pyspark.sql import DataFrame as SparkDataFrame
from pyspark.sql import functions as F
from settings import Settings
from utils import save_final_df, write_export_metadata
from views import (
    vitalstatus_view,
)

pd.options.mode.string_storage = "pyarrow"
pd.options.future.infer_string = True

FHIR_CODE_SYSTEM_ICD10 = "http://fhir.de/CodeSystem/bfarm/icd-10-gm"
FHIR_CODE_SYSTEM_VERFICATIONSTATUS = "http://hl7.org/fhir/ValueSet/condition-ver-status"
FHIR_CODE_SYSTEM_SNOMED = "http://snomed.info/sct"

# codes can look numeric (e.g. SNOMED CT or site-specific lab codes), so read them as strings to
# avoid them turning into floats ("6154" -> "6154.0") when the labs CSV is read back in
_LAB_CODE_COLUMN_DTYPES = {
    "loinc_code": "string",
    "lab_custom_code": "string",
    "lab_codeableconcept_code": "string",
}

FHIR_CODE_SYSTEM_TOD_TUMORBEDINGT = (
    "https://www.medizininformatik-initiative.de/fhir/ext/modul-onko/CodeSystem/mii-cs-onko-tod"
)
FHIR_CODE_SYSTEM_ECOG = "https://www.medizininformatik-initiative.de/fhir/ext/modul-onko/CodeSystem/mii-cs-onko-allgemeiner-leistungszustand-ecog"
FHIR_CODE_SYSTEM_VERLAUF_GESAMTBEURTEILUNG = "https://www.medizininformatik-initiative.de/fhir/ext/modul-onko/CodeSystem/mii-cs-onko-verlauf-gesamtbeurteilung"
FHIR_CODE_SYSTEM_OPS = "http://fhir.de/CodeSystem/bfarm/ops"
FHIR_CODE_SYSTEM_ATC = "http://fhir.de/CodeSystem/bfarm/atc"
FHIR_CODE_SYSTEM_ATC_US = "http://www.whocc.no/atc"
FHIR_CODE_SYSTEM_PZN = "http://fhir.de/CodeSystem/ifa/pzn"
FHIR_CODE_SYSTEM_MEDICATION_EDQM = "http://standardterms.edqm.eu"
FHIR_CODE_SYSTEM_BODYSITE = "https://www.medizininformatik-initiative.de/fhir/ext/modul-onko/CodeSystem/mii-cs-onko-strahlentherapie-zielgebiet"
FHIR_CODE_SYSTEM_GENETISCHE_VARIANTE_AUSPRAEGUNG = "https://www.medizininformatik-initiative.de/fhir/ext/modul-onko/CodeSystem/mii-cs-onko-genetische-variante-auspraegung"

FHIR_PROFILE_WEITERE_KLASSIFIKATIONEN = "https://www.medizininformatik-initiative.de/fhir/ext/modul-onko/StructureDefinition/mii-pr-onko-weitere-klassifikationen"

DATA_DICTIONARY = {
    "aml_all_patients": {
        "condition_id": "Unique identifier of the Condition resource in FHIR",
        "condition_patient_reference": "FHIR reference to the patient (Patient/{id})",
        "icd_code": "ICD-10-GM diagnosis code for AML",
        "diagnosis_recordedDate": "Date/time when the diagnosis was recorded in the system",
        "diagnosis_onsetDateTime": "Date/time when the symptoms for the specific diagnosis began",
        "deceased_boolean": "Boolean flag indicating whether the patient is deceased",
        "deceased_dateTime": "Recorded date/time of patient death",
        "deceased": "Derived column: true if deceased_boolean or deceased_dateTime is set",
        "patient_mrn": "Medical Record Number of the patient (Patient ID from Patient.identifier)",
        "birth_date": "Patient birth date",
        "gender": "Administrative gender of the patient",
        "death_caused_by_tumor": "yes/no/unknown - whether the death was caused by the tumor (from "
        + "OBDS deaths data)",
        "cause_of_death": "Cause of death encoded as an ICD-10 code (from OBDS deaths data)",
        "last_follow_up_datetime": "Date/time of the last recorded vital status of 'alive' for the "
        + "patient (from OBDS vital status data)",
    },
    "aml_all_labs": {
        "observation_id": "Unique identifier of the Observation resource",
        "observation_patient_reference": "FHIR reference to the patient (Patient/{id})",
        "loinc_code": "LOINC code of the laboratory observation",
        "loinc_display": "Human-readable LOINC description",
        "lab_custom_code": "Code of the laboratory observation from the configured fallback code "
        + "system. Only set if the observation has no LOINC code",
        "lab_custom_system": "The configured fallback code system the lab_custom_code is from. "
        + "Only set if the observation has no LOINC code",
        "lab_code_text": "Free-text description of the laboratory observation "
        + "(Observation.code.text)",
        "lab_dateTime": "Date/time when the laboratory measurement was taken (effective[x]), "
        + "or else when the result was issued",
        "lab_quantity_value": "Numeric value of the laboratory measurement",
        "lab_quantity_unit": "Unit of the laboratory measurement",
        "lab_codeableconcept_code": "Code of the lab value result (if applicable). The SNOMED CT "
        + "coding is preferred, otherwise the first coding is used",
        "lab_codeableconcept_system": "Code system of the lab_codeableconcept_code",
    },
    "aml_all_meds": {
        "medication_id": "Unique identifier of the Medication resource",
        "medication_atc_code": "ATC code of the medication",
        "medication_atc_display": "Human-readable ATC description",
        "medication_pzn_code": "PZN code of the medication",
        "medication_pzn_display": "Human-readable PZN description",
        "medication_ops_code": "OPS code of the medication",
        "ingredient": "Ingredient(s) of the medication",
    },
    "aml_all_med_reqs_stats_admins": {
        "type": "FHIR Resource type of the source",
        "id": "Unique identifier of the resource",
        "patient_reference": "FHIR reference to the patient (Patient/{id})",
        "patient_mrn": "Medical Record Number of the patient (Patient ID from referenced Patient "
        + "resource identifier)",
        "status": "Status of the medication order or statement",
        "intent": "Intent of the medication order or statement",
        "medication_reference": "FHIR Reference to the applied medication",
        "datetime": "(Start) Datetime of the medication order or statement",
        "dosage": "Dosage of the applied medication (in json representation)",
        "period_end": "End Datetime of the medication order or statement",
    },
    "df_obds_deaths": {
        "observation_id": "Unique identifier of the death Observation resource",
        "patient_mrn": "Medical Record Number of the patient (Patient ID from referenced "
        + "Patient.identifier)",
        "patient_id": "The technical patient ID (Patient/{id}) referenced in the death observation",
        "death_dateTime": "Date of death for the patient (note there may be multiple deaths per "
        + "patients if multiple causes of death are recorded. Even multiple deaths per patient "
        + "with different dates are possible due to documentation errors.)",
        "cause_of_death": "Cause of death encoded as an ICD-10 code",
        "death_caused_by_tumor": "yes/no/unknown - whether the death was caused by the tumor.",
    },
    "df_obds_vitalstatus": {
        "observation_id": "Unique identifier of the vital status Observation resource",
        "meta_profile": "FHIR meta profile of the observation",
        "observation_patient_reference": "FHIR reference to the patient (Patient/{id})",
        "effective_dateTime": "Date of the vital status assessment",
        "vitalstatus_system": "Coding system of the vital status value",
        "vitalstatus_code": "Vital status code (e.g. 'L' for alive, 'T' for deceased)",
        "patient_id": "The technical patient ID (Patient/{id}) referenced in the observation",
        "patient_mrn": "Medical Record Number of the patient (Patient ID from referenced "
        + "Patient.identifier)",
    },
    "df_obds_ecog_statuses": {
        "observation_id": "Unique identifier of the ECOG Observation resource",
        "patient_id": "The technical patient ID (Patient/{id}) referenced from the observation",
        "patient_mrn": "Medical Record Number of the patient (Patient ID from referenced "
        + "Patient.identifier)",
        "effective_dateTime": "Date of the ECOG performance status assessment",
        "ecog_performance_status": "ECOG performance status value",
    },
    "df_obds_progressions": {
        "observation_id": "Unique identifier of the tumor progression Observation resource",
        "patient_id": "The technical patient ID (Patient/{id}) referenced from the observation",
        "patient_mrn": "Medical Record Number of the patient (Patient ID from referenced "
        + "Patient.identifier)",
        "effective_dateTime": "Date of the tumor progression assessment",
        "overall_assessment_of_tumor_regression": "Tumor progression status value",
    },
    "df_obds_procedures": {
        "procedure_id": "Unique identifier of the performed procedure",
        "patient_id": "The technical patient ID (Patient/{id}) referenced from the Procedure",
        "patient_mrn": "Medical Record Number of the patient (Patient ID from referenced "
        + "Patient.identifier)",
        "performed_period_start": "Start of the procedure period",
        "performed_period_end": "End of the procedure period",
        "procedure_ops_code": "OPS code of the Procedure",
        "procedure_ops_display": "Display value of the OPS code",
        "procedure_target_bodyregion": "Target body region of the procedure",
        "procedure_used_code_text": "Free-text description of items/materials used during the "
        + "procedure (Procedure.usedCode.text)",
    },
    "df_obds_weitere_klassifikationen": {
        "observation_id": "Unique identifier of the additional classification Observation resource",
        "patient_id": "The technical patient ID (Patient/{id}) referenced from the observation",
        "patient_mrn": "Medical Record Number of the patient (Patient ID from referenced "
        + "Patient.identifier)",
        "effective_dateTime": "Date of the classification assessment",
        "code_text": "Name of the classification as text (e.g. Binet, FAB-Klassifikation)",
        "value_text": "The classification value as text",
        "value_system": "Technical system of the value, if present.",
        "value_code": "Technical code of the value, if present.",
    },
    "df_obds_systemtherapien": {
        "medication_statement_id": "Unique identifier of the systemic therapy medication resource",
        "patient_id": "The technical patient ID (Patient/{id}) referenced from the observation",
        "patient_mrn": "Medical Record Number of the patient (Patient ID from referenced",
        "medication_start_date": "When the medication was given (the therapy started)",
        "medication_text": "the name of medication/substance given",
        "medication_atc_code": "if present, the ATC code of the substance",
    },
}

HERE = Path(os.path.abspath(os.path.dirname(__file__)))


_TRAILING_ZERO_DECIMAL_RE = re.compile(r"^-?\d+\.0+$")


def _clean_patient_mrn(value):
    # Some sites emit a purely-numeric identifier.value as a JSON number
    # instead of a JSON string. Mixed with a missing identifier elsewhere in the
    # same column, pandas silently upcasts the whole column to float64, which
    # would otherwise bake a trailing ".0" into the MRN once stringified.
    if pd.isna(value):
        return pd.NA
    if isinstance(value, (float, np.floating)):
        return str(int(value)) if float(value).is_integer() else str(value)
    # Guard against MRNs already corrupted to "1234.0" by a previous pipeline run
    # (e.g. baked into an older CSV). Only strip a trailing ".0"-style decimal -
    # never touch plain digit strings, since real MRNs can be zero-padded
    # (e.g. "007123") and must not have leading zeros stripped.
    value = str(value)
    if _TRAILING_ZERO_DECIMAL_RE.match(value):
        return value.split(".", 1)[0]
    return value


def _clean_patient_mrn_series(series: pd.Series) -> pd.Series:
    return series.apply(_clean_patient_mrn).astype("string")


def _to_pandas(sdf: SparkDataFrame) -> pd.DataFrame:
    """Collects a (small enough) Spark DataFrame into pandas via Arrow."""
    return sdf.toArrow().to_pandas()


def _format_instant(column) -> Column:
    """FHIR instants (e.g. Observation.issued) are encoded as Spark timestamps: render them as
    ISO 8601 strings with offset, like the dateTime values."""
    return F.date_format(column, "yyyy-MM-dd'T'HH:mm:ssXXX")


def _clean_encoded_element(node):
    """Turns a Pathling-encoded FHIR element (parsed from to_json) back into plain FHIR JSON.

    Removes Pathling's internal fields (_fid, _value_canonicalized, ...) and applies the
    <name>_scale fields to their decimals, so 97.200000 with value_scale 1 becomes 97.2.
    """
    if isinstance(node, list):
        return [c for c in (_clean_encoded_element(v) for v in node) if c is not None]
    if not isinstance(node, dict):
        return node
    cleaned = {}
    for key, value in node.items():
        if key.startswith("_") or (key.endswith("_scale") and key[: -len("_scale")] in node):
            continue
        scale = node.get(f"{key}_scale")
        if isinstance(value, Decimal) and isinstance(scale, int):
            value = value.quantize(Decimal(1).scaleb(-scale))
            value = int(value) if scale == 0 else float(value)
        value = _clean_encoded_element(value)
        if value is None or value == [] or value == {}:
            continue
        cleaned[key] = value
    return cleaned or None


def _encoded_element_to_json(value: str | None) -> str | None:
    """Converts the to_json() output of an encoded FHIR element to FHIR JSON. A single element
    is unwrapped from its list, as FHIRPath evaluated by fhir_pyrate used to return it."""
    if not isinstance(value, str):
        return None
    element = _clean_encoded_element(json.loads(value, parse_float=Decimal))
    if isinstance(element, list) and len(element) == 1:
        element = element[0]
    if element is None:
        return None
    return json.dumps(element, default=lambda o: float(o) if isinstance(o, Decimal) else str(o))


def _as_list(value) -> list:
    """A collection column value (array or None) as a list."""
    return [] if value is None or isinstance(value, float) else list(value)


def _patient_mrn_lookup(patient_df: pd.DataFrame) -> pd.Series:
    """Maps condition_patient_reference to the (first, if several) patient MRN."""
    return (
        patient_df[["condition_patient_reference", "patient_mrn"]]
        .assign(patient_mrn=lambda x: _clean_patient_mrn_series(x["patient_mrn"]))
        .sort_values("patient_mrn")
        .drop_duplicates(subset=["condition_patient_reference"], keep="first")
        .set_index("condition_patient_reference")["patient_mrn"]
    )


def _is_deceased(df: pd.DataFrame) -> pd.Series:
    # deceased_boolean is missing for most patients: treat that as False, not as unknown
    return (
        df["deceased_boolean"].astype("boolean").fillna(False).astype(bool)
        | df["deceased_dateTime"].notna()
    )


class AMLStudy:
    def __init__(self, settings: Settings, data: DataSource):
        self.settings = settings
        self.data = data

        self.output_dir = os.path.join(settings.results_directory_path, settings.study_name.value)

        os.makedirs(self.output_dir, exist_ok=True)

        self.export_data_dictionary(self.output_dir)

    def export_data_dictionary(self, output_dir):

        for table_name, columns in DATA_DICTIONARY.items():
            df = pd.DataFrame(
                [{"column_name": col, "description": desc} for col, desc in columns.items()]
            )

            df.to_csv(
                os.path.join(output_dir, f"{table_name}_data_dictionary.csv"),
                index=False,
            )

    def _has_resource_type(self, resource_type: str) -> bool:
        if resource_type in self.data.resource_types():
            return True
        logger.warning(f"The data source contains no {resource_type} resources")
        return False

    def _of_patients(
        self, sdf: SparkDataFrame, reference_column: str, patient_list
    ) -> SparkDataFrame:
        """Keeps only the rows whose reference_column is one of the patient references."""
        patients = self.data.spark.createDataFrame(
            [(reference,) for reference in dict.fromkeys(patient_list)],
            schema=f"{reference_column} string",
        )
        return sdf.join(F.broadcast(patients), on=reference_column, how="left_semi").select(
            sdf.columns
        )

    def extract_patients(self):
        # make sure PATIENT_IDENTIFIER_SYSTEM is set
        if self.settings.fhir.patient_identifier_system is None:
            raise KeyError("Please set the variable FHIR_PATIENT_IDENTIFIER_SYSTEM")

        # using icd_codes_aml.csv as input, finding all patients with requested diagnosis
        icd_codes = pd.read_csv(HERE / "icd_codes_aml.csv", dtype=str)["icd_code"].dropna()

        icd10_coding = f"code.coding.where(system='{FHIR_CODE_SYSTEM_ICD10}')"
        conditions = self.data.view(
            "Condition",
            select=[
                {
                    "column": [
                        {"name": "condition_id", "path": "id"},
                        {"name": "condition_patient_reference", "path": "subject.reference"},
                        {"name": "icd_code", "path": f"{icd10_coding}.first().code"},
                        {"name": "diagnosis_recordedDate", "path": "recordedDate"},
                        {"name": "diagnosis_onsetDateTime", "path": "onset.ofType(dateTime)"},
                        {"name": "patient_key", "path": "subject.getReferenceKey()"},
                        {"name": "icd_codes", "path": f"{icd10_coding}.code", "collection": True},
                    ]
                }
            ],
        )
        # like the FHIR search Condition?code=<system>|<code>,...: any of the ICD-10 codings
        conditions = conditions.where(
            F.arrays_overlap("icd_codes", F.array(*[F.lit(code) for code in icd_codes]))
        ).drop("icd_codes")

        patients = self.data.view(
            "Patient",
            select=[
                {
                    "column": [
                        {"name": "patient_key", "path": "getResourceKey()"},
                        {"name": "deceased_boolean", "path": "deceased.ofType(boolean)"},
                        {"name": "deceased_dateTime", "path": "deceased.ofType(dateTime)"},
                        {"name": "patient_id", "path": "id"},
                        {
                            "name": "patient_mrn",
                            "path": "identifier.where("
                            + f"system='{self.settings.fhir.patient_identifier_system}')"
                            + ".value.first()",
                        },
                        {"name": "birth_date", "path": "birthDate"},
                        {"name": "gender", "path": "gender"},
                    ]
                }
            ],
        )
        # the Patients referenced by the AML diagnoses (_include=Condition:patient)
        patients = patients.join(
            conditions.select("patient_key").distinct(), on="patient_key", how="left_semi"
        ).drop("patient_key")

        condition_df = _to_pandas(conditions.drop("patient_key"))
        if len(condition_df) == 0:
            logger.info("Found no patients to given AML ICD codes.")
            return
        patient_df = _to_pandas(patients).drop_duplicates(subset=["patient_id"])
        patient_df["patient_mrn"] = _clean_patient_mrn_series(patient_df["patient_mrn"])

        # merging patient + condition dataframes, removing duplicates, cleaning and saving merged_df
        condition_df["condition_patient_reference_without_type"] = condition_df[
            "condition_patient_reference"
        ].str.replace("Patient/", "", regex=False)
        merged_df = condition_df.merge(
            patient_df,
            left_on="condition_patient_reference_without_type",
            right_on="patient_id",
            how="left",
        )
        merged_df = merged_df.drop(
            columns=["patient_id", "condition_patient_reference_without_type"]
        )
        merged_df = merged_df.drop_duplicates()

        # merging deceased columns into one column 'deceased' (true if deceased_dateTime
        # is set OR deceased_boolean is true)
        merged_df["deceased_dateTime"] = pd.to_datetime(
            merged_df["deceased_dateTime"], format="ISO8601", errors="raise"
        )

        merged_df["deceased"] = _is_deceased(merged_df)

        existing_mrns = set(merged_df["patient_mrn"].dropna().unique())

        obds_deaths_path = os.path.join(self.output_dir, "df_obds_deaths.csv")
        if os.path.exists(obds_deaths_path):
            logger.info("Joining obds deaths data into patient table")
            obds_deaths_df = pd.read_csv(
                obds_deaths_path,
                sep=";",
                dtype={"patient_mrn": "string"},
                usecols=[
                    "patient_mrn",
                    "death_dateTime",
                    "death_caused_by_tumor",
                    "cause_of_death",
                ],
            )
            obds_deaths_df["death_dateTime"] = pd.to_datetime(
                obds_deaths_df["death_dateTime"], format="ISO8601", errors="coerce"
            )
            obds_deaths_df = (
                obds_deaths_df[obds_deaths_df["death_dateTime"].notna()]
                .sort_values("death_dateTime")
                .drop_duplicates(subset=["patient_mrn"], keep="last")
            )
            obds_deaths_df = obds_deaths_df[obds_deaths_df["patient_mrn"].isin(existing_mrns)]
            merged_df = merged_df.merge(
                obds_deaths_df,
                on="patient_mrn",
                how="left",
            )

            death_mask = merged_df["death_dateTime"].notna()
            merged_df.loc[death_mask, "deceased_dateTime"] = merged_df.loc[
                death_mask, "death_dateTime"
            ]
            merged_df["deceased"] = _is_deceased(merged_df)
            merged_df = merged_df.drop(columns=["death_dateTime"])

        obds_vitalstatus_path = os.path.join(self.output_dir, "df_obds_vitalstatus.csv")
        if os.path.exists(obds_vitalstatus_path):
            logger.info("Joining obds vitalstatus data into patient table")
            vitalstatus_df = pd.read_csv(
                obds_vitalstatus_path,
                sep=";",
                dtype={"patient_mrn": "string"},
                usecols=["patient_mrn", "effective_dateTime", "vitalstatus_code"],
            )

            deceased_vs_df = (
                vitalstatus_df[vitalstatus_df["vitalstatus_code"] == "T"]
                .assign(
                    effective_dateTime=lambda df: pd.to_datetime(
                        df["effective_dateTime"], errors="coerce"
                    )
                )
                .dropna(subset=["effective_dateTime"])
                .sort_values("effective_dateTime")
                .drop_duplicates(subset=["patient_mrn"], keep="last")
                .rename(columns={"effective_dateTime": "vs_death_dateTime"})[
                    ["patient_mrn", "vs_death_dateTime"]
                ]
            )
            deceased_vs_df = deceased_vs_df[deceased_vs_df["patient_mrn"].isin(existing_mrns)]
            if not deceased_vs_df.empty:
                merged_df = merged_df.merge(deceased_vs_df, on="patient_mrn", how="left")
                death_mask = merged_df["vs_death_dateTime"].notna()
                merged_df.loc[death_mask, "deceased_dateTime"] = merged_df.loc[
                    death_mask, "vs_death_dateTime"
                ]
                merged_df["deceased"] = _is_deceased(merged_df)
                merged_df = merged_df.drop(columns=["vs_death_dateTime"])

            # coerce timestamp due to:
            # OutOfBoundsDatetime: Out of bounds nanosecond timestamp: 9999-12-31
            follow_up_df = (
                vitalstatus_df[vitalstatus_df["vitalstatus_code"] == "L"]
                .assign(
                    effective_dateTime=lambda df: pd.to_datetime(
                        df["effective_dateTime"], errors="coerce", format="ISO8601"
                    )
                )
                .dropna(subset=["effective_dateTime"])
                .sort_values("effective_dateTime")
                .drop_duplicates(subset=["patient_mrn"], keep="last")
                .rename(columns={"effective_dateTime": "last_follow_up_datetime"})[
                    ["patient_mrn", "last_follow_up_datetime"]
                ]
            )
            follow_up_df = follow_up_df[follow_up_df["patient_mrn"].isin(existing_mrns)]
            if not follow_up_df.empty:
                merged_df = merged_df.merge(follow_up_df, on="patient_mrn", how="left")
            else:
                merged_df["last_follow_up_datetime"] = pd.NaT

        merged_df.to_csv(os.path.join(self.output_dir, "aml_all_patients.csv"), index=False)

        logger.info(f"merged_df size: {merged_df.count()}. {merged_df.dtypes}")
        logger.info(f"patient_df size: {patient_df.count()}. {patient_df.dtypes}")

        patient_list = merged_df["condition_patient_reference"]
        patient_list.drop_duplicates(inplace=True)

        # Limit patients if configured (useful for debugging/testing)
        if self.settings.fhir.limit_patients is not None:
            total_available = len(patient_list)
            patient_list = patient_list.head(self.settings.fhir.limit_patients)
            logger.info(
                f"Limited patient list to {self.settings.fhir.limit_patients} patients "
                f"(total available: {total_available})"
            )

        self.extract_encounters(patient_list=patient_list)
        self.extract_conditions(patient_list=patient_list)
        self.extract_labs(patient_list=patient_list)
        self.extract_procedures(patient_list=patient_list)

    def extract_encounters(self, patient_list):
        if not self._has_resource_type("Encounter"):
            logger.info("Found no encounters to given patients.")
            return

        patient_df = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_patients.csv"), dtype={"patient_mrn": "string"}
        )

        act_code_class = "class.where(system='http://terminology.hl7.org/CodeSystem/v3-ActCode')"
        encounters = self.data.view(
            "Encounter",
            select=[
                {
                    "column": [
                        {"name": "encounter_id", "path": "id"},
                        {"name": "encounter_patient_reference", "path": "subject.reference"},
                        {"name": "status", "path": "status"},
                        {"name": "enc_class_code", "path": f"{act_code_class}.first().code"},
                        {"name": "enc_class_display", "path": f"{act_code_class}.first().display"},
                        {"name": "enc_period_start", "path": "period.start"},
                        {"name": "enc_period_end", "path": "period.end"},
                    ]
                },
            ],
        )
        enc_df = _to_pandas(
            self._of_patients(encounters, "encounter_patient_reference", patient_list)
        )

        if len(enc_df) > 0:
            enc_df["patient_mrn"] = enc_df["encounter_patient_reference"].map(
                _patient_mrn_lookup(patient_df)
            )

            enc_df.to_csv(os.path.join(self.output_dir, "aml_all_encounters.csv"), index=False)

            logger.info(f"all_encs_df size: {enc_df.count()}. {enc_df.dtypes}")
        else:
            logger.info("Found no encounters to given patients.")

    def extract_conditions(self, patient_list):
        patient_df = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_patients.csv"), dtype={"patient_mrn": "string"}
        )

        conditions = self.data.view(
            "Condition",
            select=[
                {
                    "column": [
                        {"name": "condition_id", "path": "id"},
                        {"name": "all_condition_patient_reference", "path": "subject.reference"},
                        {
                            "name": "icd_code",
                            "path": f"code.coding.where(system='{FHIR_CODE_SYSTEM_ICD10}')"
                            + ".first().code",
                        },
                        {"name": "diagnosis_recordedDate", "path": "recordedDate"},
                        {"name": "diagnosis_onsetDateTime", "path": "onset.ofType(dateTime)"},
                        {"name": "condition_encounter_reference", "path": "encounter.reference"},
                        {
                            "name": "condition_verificationStatus",
                            "path": "code.coding.where("
                            + f"system='{FHIR_CODE_SYSTEM_VERFICATIONSTATUS}').first().code",
                        },
                    ]
                }
            ],
        )
        con_df = _to_pandas(
            self._of_patients(conditions, "all_condition_patient_reference", patient_list)
        )

        if len(con_df) > 0:
            con_df["patient_mrn"] = con_df["all_condition_patient_reference"].map(
                _patient_mrn_lookup(patient_df)
            )

            con_df.to_csv(os.path.join(self.output_dir, "aml_all_conditions.csv"), index=False)

            logger.info(f"all_conds_df size: {con_df.count()}. {con_df.dtypes}")
        else:
            logger.info("Found no conditions to given patients.")

    def extract_labs(self, patient_list):
        patient_df = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_patients.csv"), dtype={"patient_mrn": "string"}
        )

        loinc_coding = f"code.coding.where(system='{FHIR_SYSTEM_LOINC}').first()"
        value_coding = "value.ofType(CodeableConcept).coding"
        value_snomed_coding = f"{value_coding}.where(system='{FHIR_CODE_SYSTEM_SNOMED}').first()"
        lab_fallback_code_system = self.settings.aml.lab_fallback_code_system
        custom_coding = f"code.coding.where(system='{lab_fallback_code_system}').first()"

        columns = [
            {"name": "observation_id", "path": "id"},
            {"name": "observation_patient_reference", "path": "subject.reference"},
            {"name": "loinc_code", "path": f"{loinc_coding}.code"},
            {"name": "loinc_display", "path": f"{loinc_coding}.display"},
            {"name": "lab_code_text", "path": "code.text"},
            {"name": "effective_datetime", "path": "effective.ofType(dateTime)"},
            {"name": "effective_period_start", "path": "effective.ofType(Period).start"},
            {"name": "effective_instant", "path": "effective.ofType(instant)"},
            {"name": "issued", "path": "issued"},
            {"name": "lab_quantity_value", "path": "value.ofType(Quantity).value"},
            {"name": "lab_quantity_unit", "path": "value.ofType(Quantity).code"},
            {"name": "value_snomed_code", "path": f"{value_snomed_coding}.code"},
            {"name": "value_snomed_system", "path": f"{value_snomed_coding}.system"},
            {"name": "value_first_code", "path": f"{value_coding}.first().code"},
            {"name": "value_first_system", "path": f"{value_coding}.first().system"},
        ]
        if lab_fallback_code_system:
            logger.info(
                f"Using {lab_fallback_code_system} as the lab code system if no LOINC is available"
            )
            columns += [
                {"name": "custom_code", "path": f"{custom_coding}.code"},
                {"name": "custom_system", "path": f"{custom_coding}.system"},
            ]

        labs = self.data.view(
            "Observation",
            select=[{"column": columns}],
            where=[
                {
                    "path": "category.coding.where(system='http://terminology.hl7.org/CodeSystem/"
                    + "observation-category' and code='laboratory').exists()"
                }
            ],
        )
        labs = self._of_patients(labs, "observation_patient_reference", patient_list)

        # prefer the SNOMED CT coding of the value, fall back to the first coding of any system
        has_snomed = F.col("value_snomed_system").isNotNull()
        # the fallback code is only used if the Observation.code doesn't contain a LOINC code
        no_loinc = F.col("loinc_code").isNull()
        labs = labs.select(
            "observation_id",
            "observation_patient_reference",
            "loinc_code",
            "loinc_display",
            "lab_code_text",
            F.coalesce(
                "effective_datetime",
                "effective_period_start",
                _format_instant("effective_instant"),
                _format_instant("issued"),
            ).alias("lab_dateTime"),
            "lab_quantity_value",
            "lab_quantity_unit",
            F.when(has_snomed, F.col("value_snomed_code"))
            .otherwise(F.col("value_first_code"))
            .alias("lab_codeableconcept_code"),
            F.when(has_snomed, F.col("value_snomed_system"))
            .otherwise(F.col("value_first_system"))
            .alias("lab_codeableconcept_system"),
            (F.when(no_loinc, F.col("custom_code")) if lab_fallback_code_system else F.lit(None))
            .cast("string")
            .alias("lab_custom_code"),
            (F.when(no_loinc, F.col("custom_system")) if lab_fallback_code_system else F.lit(None))
            .cast("string")
            .alias("lab_custom_system"),
        )

        lab_df = _to_pandas(labs)

        if len(lab_df) > 0:
            lab_df["patient_mrn"] = lab_df["observation_patient_reference"].map(
                _patient_mrn_lookup(patient_df)
            )

            lab_df.to_csv(os.path.join(self.output_dir, "aml_all_labs.csv"), index=False)

            logger.info(f"all_labs_df size: {lab_df.count()}. {lab_df.dtypes}")

            self.post_process_lab_values(lab_df)
        else:
            logger.info("Found no lab values to given patients.")

    _ATC_CODING = (
        f"coding.where(system = '{FHIR_CODE_SYSTEM_ATC_US}' or system = '{FHIR_CODE_SYSTEM_ATC}')"
    )

    _MEDICATION_COLUMNS = [
        {"name": "medication_id", "path": "getResourceKey()"},
        {"name": "medication_atc_code", "path": f"code.{_ATC_CODING}.first().code"},
        {"name": "medication_code_text", "path": "code.text"},
        {
            "name": "medication_pzn_code",
            "path": f"code.coding.where(system = '{FHIR_CODE_SYSTEM_PZN}').first().code",
        },
        {
            "name": "medication_pzn_display",
            "path": f"code.coding.where(system = '{FHIR_CODE_SYSTEM_PZN}').first().display",
        },
        {
            "name": "medication_ops_code",
            "path": f"code.coding.where(system = '{FHIR_CODE_SYSTEM_OPS}').first().code",
        },
        {
            "name": "medication_ops_version",
            "path": f"code.coding.where(system = '{FHIR_CODE_SYSTEM_OPS}').first().version",
        },
        {
            "name": "medication_form_code",
            "path": "form.coding"
            + f".where(system = '{FHIR_CODE_SYSTEM_MEDICATION_EDQM}').first().code",
        },
        {
            "name": "medication_form_display",
            "path": "form.coding"
            + f".where(system = '{FHIR_CODE_SYSTEM_MEDICATION_EDQM}').first().display",
        },
        {
            "name": "ingredient_texts",
            "path": "ingredient.item.ofType(CodeableConcept).text",
            "collection": True,
        },
        {
            "name": "ingredient_displays",
            "path": "ingredient.item.ofType(Reference).display",
            "collection": True,
        },
    ]

    def _read_element_as_json(self, resource_type: str, element: str) -> SparkDataFrame:
        """The resource id and one (complex) element of it as JSON, as encoded by Pathling."""
        return self.data.read(resource_type).select("id", F.to_json(F.col(element)).alias(element))

    def _fetch_medication_resource(
        self,
        patient_df: pd.DataFrame,
        resource_type: str,
        dosage_element: str,
        datetime_paths: list[str],
        period_element: str | None = None,
    ) -> tuple[pd.DataFrame | None, pd.DataFrame | None]:
        """The resource_type (MedicationRequest/-Statement/-Administration) resources of the
        patients and the Medication resources they reference.

        datetime is the first of datetime_paths that is set, or else the start of the
        period_element. period_end is the end of the period_element.
        """
        if not self._has_resource_type(resource_type):
            return None, None

        def route_coding(system: str) -> str:
            return f"{dosage_element}.route.coding.where(system = '{system}').first()"

        columns = [
            {"name": "id", "path": "id"},
            {"name": "patient_reference", "path": "subject.reference"},
            {"name": "status", "path": "status"},
            {"name": "medication_reference", "path": "medication.ofType(Reference).reference"},
            {
                "name": "medication_route_snomed_code",
                "path": f"{route_coding(FHIR_CODE_SYSTEM_SNOMED)}.code",
            },
            {
                "name": "medication_route_snomed_display",
                "path": f"{route_coding(FHIR_CODE_SYSTEM_SNOMED)}.display",
            },
            {
                "name": "medication_route_edqm_code",
                "path": f"{route_coding(FHIR_CODE_SYSTEM_MEDICATION_EDQM)}.code",
            },
            {
                "name": "medication_route_edqm_display",
                "path": f"{route_coding(FHIR_CODE_SYSTEM_MEDICATION_EDQM)}.display",
            },
            {
                "name": "medication_codeableconcept_code",
                "path": f"medication.ofType(CodeableConcept).{self._ATC_CODING}.first().code",
            },
        ]
        if resource_type == "MedicationRequest":
            columns.append({"name": "intent", "path": "intent"})
        columns += [
            {"name": f"datetime_{i}", "path": path} for i, path in enumerate(datetime_paths)
        ]
        datetimes = [F.col(f"datetime_{i}") for i in range(len(datetime_paths))]
        if period_element:
            columns += [
                {"name": "period_start", "path": f"{period_element}.start"},
                {"name": "period_end", "path": f"{period_element}.end"},
            ]
            datetimes.append(F.col("period_start"))

        resources = self.data.view(resource_type, select=[{"column": columns}])
        resources = resources.withColumn("datetime", F.coalesce(*datetimes))
        if "intent" not in resources.columns:
            resources = resources.withColumn("intent", F.lit(None).cast("string"))
        if "period_end" not in resources.columns:
            resources = resources.withColumn("period_end", F.lit(None).cast("string"))
        resources = self._of_patients(
            resources, "patient_reference", patient_df["condition_patient_reference"].dropna()
        )
        resources = resources.join(
            self._read_element_as_json(resource_type, dosage_element).withColumnRenamed(
                dosage_element, "dosage"
            ),
            on="id",
            how="left",
        ).withColumn("type", F.lit(resource_type))

        resource_df = _to_pandas(resources)
        if len(resource_df) == 0:
            logger.info(f"Found no {resource_type}/Medication FHIR resources")
            return None, None

        resource_df["dosage"] = resource_df["dosage"].map(_encoded_element_to_json)
        resource_df = resource_df[
            [
                "type",
                "id",
                "patient_reference",
                "status",
                "medication_reference",
                "medication_route_snomed_code",
                "medication_route_snomed_display",
                "medication_route_edqm_code",
                "medication_route_edqm_display",
                "intent",
                "datetime",
                "period_end",
                "dosage",
                "medication_codeableconcept_code",
            ]
        ].drop_duplicates(subset=["type", "id"])

        # the referenced Medication resources (_include=<resource_type>:medication)
        medication_df = None
        if self._has_resource_type("Medication"):
            medication_refs = list(resource_df["medication_reference"].dropna().unique())
            medications = self.data.view(
                "Medication",
                select=[{"column": [{"name": "id", "path": "id"}, *self._MEDICATION_COLUMNS]}],
            )
            medications = self._of_patients(medications, "medication_id", medication_refs)
            medications = medications.join(
                self._read_element_as_json("Medication", "ingredient"), on="id", how="left"
            ).drop("id")
            medication_df = _to_pandas(medications).drop_duplicates(subset=["medication_id"])
            medication_df["ingredient"] = medication_df["ingredient"].map(_encoded_element_to_json)
            # the text or display of all ingredients
            medication_df["medication_ingredient_text"] = medication_df.apply(
                lambda row: (
                    ", ".join(
                        [*_as_list(row["ingredient_texts"]), *_as_list(row["ingredient_displays"])]
                    )
                    or None
                ),
                axis=1,
            )
            medication_df = medication_df.drop(columns=["ingredient_texts", "ingredient_displays"])
            ingredient = medication_df.pop("ingredient")
            medication_df["ingredient"] = ingredient

        mrn_per_ref = patient_df.groupby("condition_patient_reference")["patient_mrn"].nunique()
        conflicting = mrn_per_ref[mrn_per_ref > 1]
        if not conflicting.empty:
            logger.warning(
                "Multiple distinct patient_mrn values found for {} patient reference(s); "
                "the first (sorted) MRN will be used: {}",
                len(conflicting),
                conflicting.index.tolist(),
            )
        resource_df["patient_mrn"] = resource_df["patient_reference"].map(
            _patient_mrn_lookup(patient_df)
        )

        logger.info(f"all_{resource_type}_df size: {len(resource_df)}. {resource_df.dtypes}")
        return resource_df, medication_df

    def load_ops_codes(self, filepath):
        ops_code_map = {}
        with open(filepath, encoding="utf-8") as file:
            content = csv.reader(file, delimiter=";")
            for row in content:
                if len(row) >= 9:
                    code = row[6]
                    title = row[8]
                    ops_code_map[code] = title
        return ops_code_map

    def extract_meds(self):
        patient_df = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_patients.csv"), dtype={"patient_mrn": "string"}
        )

        logger.info("Fetching MedicationRequest")
        med_req_df, med_df_1 = self._fetch_medication_resource(
            patient_df=patient_df,
            resource_type="MedicationRequest",
            dosage_element="dosageInstruction",
            datetime_paths=["dosageInstruction.timing.event.first()", "authoredOn"],
        )

        logger.info("Fetching MedicationStatement")
        med_statement_df, med_df_2 = self._fetch_medication_resource(
            patient_df=patient_df,
            resource_type="MedicationStatement",
            dosage_element="dosage",
            datetime_paths=["effective.ofType(dateTime)"],
            period_element="effective.ofType(Period)",
        )

        logger.info("Fetching MedicationAdministration")
        med_administration_df, med_df_3 = self._fetch_medication_resource(
            patient_df=patient_df,
            resource_type="MedicationAdministration",
            dosage_element="dosage",
            datetime_paths=["effective.ofType(dateTime)"],
            period_element="effective.ofType(Period)",
        )
        if med_req_df is None and med_statement_df is None and med_administration_df is None:
            logger.info("Found no medication data to given patients")
            return

        logger.info("Combining medication data from different resource types")
        med_df = pd.concat([med_df_1, med_df_2, med_df_3])

        if "medication_atc_code" in med_df.columns:
            logger.info("Mapping ATC codes to display values using Excel sheet")
            atc_mapping_df = pd.read_excel(
                HERE / "ATC GKV-AI 2026.xlsx",
                sheet_name="WIdO-Index 2026 alphabetisch",
                usecols=["ATC-Code", "ATC-Bedeutung"],
            )
            logger.info("Loaded ATC mapping with {} entries", len(atc_mapping_df))
            med_df = med_df.merge(
                atc_mapping_df.rename(
                    columns={
                        "ATC-Code": "medication_atc_code",
                        "ATC-Bedeutung": "medication_atc_display",
                    }
                ),
                on="medication_atc_code",
                how="left",
            )

        logger.info("all_meds_df: {}", med_df.count())
        med_df.drop_duplicates(subset=["medication_id"], inplace=True)
        logger.info("all_meds_df after removing duplicates: {}", med_df.count())

        if "medication_ops_code" in med_df.columns:
            logger.info("Loading OPS mappings")
            ops_mapping = self.load_ops_codes(HERE / "ops2026syst_kodes.txt")
            med_df["medication_ops_display"] = med_df["medication_ops_code"].map(ops_mapping)

        for col in [
            "medication_code_text",
            "medication_atc_display",
            "medication_ops_display",
            "medication_pzn_display",
            "medication_ingredient_text",
        ]:
            if col not in med_df.columns:
                med_df[col] = None

        med_df["text"] = (
            med_df[
                [
                    "medication_atc_display",
                    "medication_ops_display",
                    "medication_code_text",
                    "medication_ingredient_text",
                    "medication_pzn_display",
                ]
            ]
            .bfill(axis=1)
            .iloc[:, 0]
        )

        med_df.to_csv(os.path.join(self.output_dir, "aml_all_meds.csv"), index=False)

        req_stat_admin_df = pd.concat([med_req_df, med_statement_df, med_administration_df])

        if "period_end" not in req_stat_admin_df.columns:
            req_stat_admin_df["period_end"] = pd.NaT

        if "medication_codeableconcept_code" in req_stat_admin_df.columns:
            logger.info("Mapping ATC codes to display values using Excel sheet")
            atc_mapping_df = pd.read_excel(
                HERE / "ATC GKV-AI 2026.xlsx",
                sheet_name="WIdO-Index 2026 alphabetisch",
                usecols=["ATC-Code", "ATC-Bedeutung"],
            )
            logger.info("Loaded ATC mapping with {} entries", len(atc_mapping_df))
            req_stat_admin_df = req_stat_admin_df.merge(
                atc_mapping_df.rename(
                    columns={
                        "ATC-Code": "medication_codeableconcept_code",
                        "ATC-Bedeutung": "medication_codeableconcept_display",
                    }
                ),
                on="medication_codeableconcept_code",
                how="left",
            )

        req_stat_admin_df.to_csv(
            os.path.join(self.output_dir, "aml_all_med_reqs_stats_admins.csv"), index=False
        )

    def extract_procedures(self, patient_list):
        patient_df = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_patients.csv"), dtype={"patient_mrn": "string"}
        )

        ops_coding = f"code.coding.where(system = '{FHIR_CODE_SYSTEM_OPS}').first()"
        procedures = self.data.view(
            "Procedure",
            select=[
                {
                    "column": [
                        {"name": "procedure_id", "path": "id"},
                        {"name": "procedure_patient_reference", "path": "subject.reference"},
                        {"name": "procedure_ops_code", "path": f"{ops_coding}.code"},
                        {"name": "procedure_ops_version", "path": f"{ops_coding}.version"},
                        {"name": "performed_datetime", "path": "performed.ofType(dateTime)"},
                        {"name": "performed_start", "path": "performed.ofType(Period).start"},
                        {"name": "procedure_status", "path": "status"},
                    ]
                }
            ],
        )
        procedures = self._of_patients(procedures, "procedure_patient_reference", patient_list)
        procedures = procedures.select(
            "procedure_id",
            "procedure_patient_reference",
            "procedure_ops_code",
            "procedure_ops_version",
            F.coalesce("performed_datetime", "performed_start").alias("timestamp"),
            "procedure_status",
        )
        procedure_df = _to_pandas(procedures)

        logger.info("Loading OPS mappings")
        ops_mapping = self.load_ops_codes(HERE / "ops2026syst_kodes.txt")
        procedure_df["procedure_ops_display"] = procedure_df["procedure_ops_code"].map(ops_mapping)

        # Export unmapped OPS codes (distinct by version + code)
        unmapped_ops = (
            procedure_df[
                procedure_df["procedure_ops_display"].isna()
                & procedure_df["procedure_ops_code"].notna()
            ][["procedure_ops_version", "procedure_ops_code"]]
            .drop_duplicates()
            .sort_values(["procedure_ops_version", "procedure_ops_code"])
        )

        unmapped_ops.to_csv(
            os.path.join(self.output_dir, "aml_unmapped_procedure_ops_codes.csv"), index=False
        )

        procedure_df["patient_mrn"] = procedure_df["procedure_patient_reference"].map(
            _patient_mrn_lookup(patient_df)
        )

        procedure_df.to_csv(os.path.join(self.output_dir, "aml_all_procedures.csv"), index=False)

        logger.info(f"all_procedures_df size: {procedure_df.count()}. {procedure_df.dtypes}")

    def join_with_drug_data(self):
        zenzy_patient_ids = (
            pd.read_csv(
                os.path.join(self.settings.aml.csv_input_file),
                sep=";",
                encoding="latin1",
                engine="python",
                quotechar='"',
            )[self.settings.aml.csv_patient_column]
            .dropna()
            .drop_duplicates()
        )
        patient_df = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_patients.csv"), dtype={"patient_mrn": "string"}
        )
        patient_ids = patient_df["patient_mrn"].dropna().astype(str).str.strip()
        filtered_ids = zenzy_patient_ids[zenzy_patient_ids.isin(patient_ids)]
        filtered_refs = (
            patient_df[patient_df["patient_mrn"].isin(filtered_ids)]["condition_patient_reference"]
            .dropna()
            .drop_duplicates()
        )

        logger.info("Zenzy input data patient count: {}", len(zenzy_patient_ids))
        logger.info("Matched with AML cohort patient count: {}", len(filtered_ids))

        if len(filtered_ids) > 0:
            lab_df = pd.read_csv(
                os.path.join(self.output_dir, "aml_all_labs.csv"),
                sep=",",
                dtype={"lab_quantity_value": "float", **_LAB_CODE_COLUMN_DTYPES},
                parse_dates=["lab_dateTime"],
            )
            matched_lab_df = lab_df[lab_df["observation_patient_reference"].isin(filtered_refs)]
            matched_lab_df.to_csv(
                os.path.join(self.output_dir, "aml_matched_zenzy_labs.csv"), index=False
            )
            logger.info("matched_zenzy_labs_df size: {}", matched_lab_df.count())
            logger.info(
                "Found labs for {} patients",
                len(pd.unique(matched_lab_df["observation_patient_reference"])),
            )
        else:
            logger.info("Found no match between Zenzy input data and AML patients.")

    def post_process_lab_values(self, lab_df):

        processed = (
            lab_df.astype(str)
            .groupby(
                [
                    "loinc_code",
                    "loinc_display",
                    "lab_custom_system",
                    "lab_custom_code",
                    "lab_quantity_unit",
                    "lab_codeableconcept_system",
                    "lab_codeableconcept_code",
                ],
                # most rows only have a subset of these columns set, e.g. either a LOINC or
                # a custom code, either a quantity or a coded value
                dropna=False,
            )
            .size()
            .reset_index(name="num_labs")
            .sort_values(by="num_labs", ascending=False)
        )

        processed.to_csv(os.path.join(self.output_dir, "aml_labs_counts.csv"), index=False)

    def extract_from_obds(self):
        # 1. get all conditions with the AML icd codes
        # 2. get the death observations for these patients with cause of death and date of death
        # 3. get the referenced patients for these conditions with their identifier
        # 4. get the ecog score
        # 5. get the verlauf data
        # 6. get weitere klassifikationen

        if not self.settings.fhir.patient_identifier_system:
            raise ValueError("Please set the variable FHIR_PATIENT_IDENTIFIER_SYSTEM")

        patients = self.data.view(
            "Patient",
            select=[
                {
                    "column": [
                        {
                            "path": "getResourceKey()",
                            "name": "patient_id",
                        },
                        {
                            "path": "identifier.where("
                            + f"system='{self.settings.fhir.patient_identifier_system}').value",
                            "name": "patient_mrn",
                        },
                    ],
                }
            ],
        )

        conditions = self.data.view(
            "Condition",
            select=[
                {
                    "column": [
                        {
                            "path": "getResourceKey()",
                            "name": "condition_id",
                        },
                        {
                            "path": "subject.getReferenceKey()",
                            "name": "condition_patient_reference",
                        },
                        {
                            "path": f"extension('{FHIR_SYSTEMS_CONDITION_ASSERTED_DATE}')"
                            + ".value.ofType(dateTime)",
                            "name": "diagnosis_assertedDateTime",
                        },
                        {
                            "path": "recordedDate",
                            "name": "diagnosis_recordedDate",
                        },
                        {
                            "path": "onset.ofType(dateTime)",
                            "name": "diagnosis_onsetDateTime",
                        },
                        {
                            "path": f"code.coding.where(system = '{FHIR_CODE_SYSTEM_ICD10}').code",
                            "name": "icd_code",
                        },
                        {
                            "path": "meta.profile.first()",
                            "name": "meta_profile",
                        },
                    ],
                }
            ],
        )

        icd_codes_aml = self.data.spark.read.csv(
            (HERE / "icd_codes_aml.csv").as_posix(), header=True
        )

        aml_conditions = conditions.join(
            icd_codes_aml, conditions.icd_code == icd_codes_aml.icd_code, "inner"
        )

        aml_conditions = aml_conditions.join(
            patients.select("patient_id", "patient_mrn"),
            aml_conditions.condition_patient_reference == patients.patient_id,
            "left",
        )

        logger.info(f"Found {aml_conditions.count()} Conditions with AML ICD code")
        aml_conditions.show()

        save_final_df(aml_conditions, self.settings, suffix="obds_conditions")

        aml_patient_references = aml_conditions.select("condition_patient_reference").distinct()
        aml_condition_ids = [
            row["condition_id"] for row in aml_conditions.select("condition_id").collect()
        ]

        all_conditions = (
            conditions.join(
                aml_patient_references,
                on="condition_patient_reference",
                how="inner",
            )
            # AML-Diagnosen entfernen
            .join(
                icd_codes_aml.select("icd_code").distinct(),
                on="icd_code",
                how="left_anti",
            )
        )

        patient_lookup = patients.select(
            "patient_id",
            "patient_mrn",
        )

        all_conditions = all_conditions.join(
            patient_lookup,
            all_conditions.condition_patient_reference == patient_lookup.patient_id,
            "left",
        )
        logger.info(f"Found {all_conditions.count()} non-AML Conditions for all AML patients")
        all_conditions.show()

        save_final_df(all_conditions, self.settings, suffix="obds_all_conditions")

        deaths = self.data.view(
            "Observation",
            select=[
                {
                    "column": [
                        {
                            "path": "getResourceKey()",
                            "name": "observation_id",
                        },
                        {
                            "path": "subject.getReferenceKey()",
                            "name": "observation_patient_reference",
                        },
                        {
                            "path": "effective.ofType(dateTime)",
                            "name": "death_dateTime",
                        },
                        {
                            "path": "interpretation.coding.where(system = "
                            + f"'{FHIR_CODE_SYSTEM_TOD_TUMORBEDINGT}').code",
                            "name": "death_caused_by_tumor",
                        },
                        {
                            "path": "value.ofType(CodeableConcept).coding"
                            + f".where(system = '{FHIR_CODE_SYSTEM_ICD10}').code",
                            "name": "cause_of_death",
                        },
                    ],
                }
            ],
            where=[
                {
                    "description": "Only death observations",
                    "path": f"code.coding.where(system='{FHIR_CODE_SYSTEM_SNOMED}' "
                    + "and code='184305005').exists()",
                }
            ],
        )

        deaths.show()

        deaths = deaths.join(
            aml_patient_references,
            deaths.observation_patient_reference == conditions.condition_patient_reference,
            "inner",
        )

        deaths = deaths.join(
            patients.select("patient_id", "patient_mrn"),
            deaths.observation_patient_reference == patients.patient_id,
            "left",
        )

        logger.info(f"Found {deaths.count()} deaths with AML patient matches")
        deaths.show()

        save_final_df(
            deaths,
            self.settings,
            suffix="obds_deaths",
        )

        ecogs = self.data.view(
            "Observation",
            select=[
                {
                    "column": [
                        {
                            "path": "getResourceKey()",
                            "name": "observation_id",
                        },
                        {
                            "path": "subject.getReferenceKey()",
                            "name": "observation_patient_reference",
                        },
                        {
                            "path": "effective.ofType(dateTime)",
                            "name": "effective_dateTime",
                        },
                        {
                            "path": "value.ofType(CodeableConcept).coding"
                            + f".where(system = '{FHIR_CODE_SYSTEM_ECOG}').code",
                            "name": "ecog_performance_status",
                        },
                    ],
                }
            ],
            where=[
                {
                    "description": "Only ecog observations",
                    "path": f"code.coding.where(system='{FHIR_CODE_SYSTEM_SNOMED}' "
                    + "and code='423740007').exists()",
                }
            ],
        )

        ecogs.show()

        ecogs = ecogs.join(
            aml_patient_references,
            ecogs.observation_patient_reference == conditions.condition_patient_reference,
            "inner",
        ).select(ecogs["*"])

        ecogs = ecogs.join(
            patients.select("patient_id", "patient_mrn"),
            ecogs.observation_patient_reference == patients.patient_id,
            "left",
        )

        save_final_df(
            ecogs,
            self.settings,
            suffix="obds_ecog_statuses",
        )

        progressions = self.data.view(
            "Observation",
            select=[
                {
                    "column": [
                        {
                            "path": "getResourceKey()",
                            "name": "observation_id",
                        },
                        {
                            "path": "subject.getReferenceKey()",
                            "name": "observation_patient_reference",
                        },
                        {
                            "path": "focus.first().getReferenceKey()",
                            "name": "observation_condition_reference",
                        },
                        {
                            "path": "effective.ofType(dateTime)",
                            "name": "effective_dateTime",
                        },
                        {
                            "path": "value.ofType(CodeableConcept).coding"
                            + f".where(system = '{FHIR_CODE_SYSTEM_VERLAUF_GESAMTBEURTEILUNG}')"
                            + ".code",
                            "name": "overall_assessment_of_tumor_regression",
                        },
                    ],
                }
            ],
            where=[
                {
                    "description": "Only 'Status of regression of tumor' observations",
                    "path": f"code.coding.where(system='{FHIR_CODE_SYSTEM_SNOMED}' "
                    + "and code='396432002').exists()",
                }
            ],
        )

        progressions.show()

        # Verlauf-Observations reference the Condition they belong to via
        # Observation.focus. Filter on that directly rather than on the patient
        # reference, since a patient's progressions otherwise include every tumor
        # they have, not just the AML diagnosis.
        progressions = progressions.filter(
            F.col("observation_condition_reference").isin(aml_condition_ids)
        )

        progressions = progressions.join(
            patients.select("patient_id", "patient_mrn"),
            progressions.observation_patient_reference == patients.patient_id,
            "left",
        )

        save_final_df(
            progressions,
            self.settings,
            suffix="obds_progressions",
        )

        medication_statements = self.data.view(
            "MedicationStatement",
            select=[
                {
                    "column": [
                        {
                            "description": "MedicationStatement ID",
                            "path": "getResourceKey()",
                            "name": "medication_statement_id",
                        },
                        {
                            "description": "Patient ID",
                            "path": "subject.getReferenceKey()",
                            "name": "patient_reference",
                        },
                        {
                            "description": "Condition ID",
                            "path": "reasonReference.getReferenceKey()",
                            "name": "condition_id",
                        },
                        {
                            "description": "Effective Start Date",
                            "path": "effective.ofType(Period).start",
                            "name": "medication_start_date",
                        },
                        {
                            "description": "Medication Text",
                            "path": "medication.ofType(CodeableConcept).text",
                            "name": "statement_medication_text",
                        },
                        {
                            "description": "Medication Code",
                            "path": "medication.ofType(CodeableConcept).coding"
                            + ".where(system='http://fhir.de/CodeSystem/bfarm/atc').code",
                            "name": "statement_medication_atc_code",
                        },
                        {
                            "description": "Medication Reference",
                            "path": "medication.ofType(Reference).getReferenceKey()",
                            "name": "medication_reference",
                        },
                    ],
                }
            ],
        )

        medication_statements.show()

        medications = self.data.view(
            "Medication",
            select=[
                {
                    "column": [
                        {
                            "description": "Medication ID",
                            "path": "getResourceKey()",
                            "name": "medication_id",
                        },
                        {
                            "description": "Medication ATC Code",
                            "path": "code.coding.where(system='http://fhir.de/CodeSystem/bfarm/atc').first().code",
                            "name": "medication_medication_atc_code",
                        },
                        {
                            "description": "Medication Text",
                            "path": "code.text",
                            "name": "medication_medication_text",
                        },
                    ],
                }
            ],
        )

        medications.show()

        medication_statements = (
            medication_statements.join(
                medications,
                medication_statements.medication_reference == medications.medication_id,
                how="left",
            )
            .withColumn(
                "medication_text",
                F.coalesce(F.col("statement_medication_text"), F.col("medication_medication_text")),
            )
            .withColumn(
                "medication_atc_code",
                F.coalesce(
                    F.col("statement_medication_atc_code"), F.col("medication_medication_atc_code")
                ),
            )
            .select(
                "medication_statement_id",
                "patient_reference",
                "condition_id",
                "medication_start_date",
                "medication_text",
                "medication_atc_code",
            )
        )

        medication_statements.show()

        medication_statements = medication_statements.join(
            aml_patient_references,
            medication_statements.patient_reference == conditions.condition_patient_reference,
            "inner",
        ).select(medication_statements["*"])

        medication_statements = medication_statements.join(
            patients.select("patient_id", "patient_mrn"),
            medication_statements.patient_reference == patients.patient_id,
            "left",
        )

        filtered_medication_statements = medication_statements.filter(
            F.col("condition_id").isin(aml_condition_ids)
        )

        save_final_df(
            filtered_medication_statements,
            self.settings,
            suffix="obds_systemtherapien",
        )

        procedures = self.data.view(
            "Procedure",
            select=[
                {
                    "column": [
                        {
                            "path": "getResourceKey()",
                            "name": "procedure_id",
                        },
                        {
                            "path": "subject.getReferenceKey()",
                            "name": "procedure_patient_reference",
                        },
                        {
                            "path": "reasonReference.getReferenceKey()",
                            "name": "procedure_condition_reference",
                        },
                        {
                            "path": "code.ofType(CodeableConcept).coding"
                            + f".where(system = '{FHIR_CODE_SYSTEM_OPS}')"
                            + ".code",
                            "name": "procedure_ops_code",
                        },
                        {
                            "path": "code.ofType(CodeableConcept).coding"
                            + f".where(system = '{FHIR_CODE_SYSTEM_OPS}')"
                            + ".display",
                            "name": "procedure_ops_display",
                        },
                        {
                            "path": "bodySite.coding"
                            + f".where(system = '{FHIR_CODE_SYSTEM_BODYSITE}')"
                            + ".code",
                            "name": "procedure_target_bodyregion",
                        },
                        {
                            "path": "usedCode.first().text",
                            "name": "procedure_used_code_text",
                        },
                        {
                            "path": "performed.ofType(Period).start",
                            "name": "performed_period_start",
                        },
                        {"path": "performed.ofType(Period).end", "name": "performed_period_end"},
                    ],
                },
            ],
            where=[
                {
                    "description": "Only Procedures with OPS code",
                    "path": f"code.coding.where(system='{FHIR_CODE_SYSTEM_OPS}').exists()",
                }
            ],
        )

        procedures.show()

        # Procedures reference the tumor diagnosis they were performed for via
        # Procedure.reasonReference. Filter on that directly rather than on the
        # patient reference, since a patient's procedures otherwise include every
        # tumor they have, not just the AML diagnosis.
        procedures = procedures.filter(
            F.col("procedure_condition_reference").isin(aml_condition_ids)
        )

        procedures = procedures.join(
            patients.select("patient_id", "patient_mrn"),
            procedures.procedure_patient_reference == patients.patient_id,
            "left",
        )

        save_final_df(
            procedures,
            self.settings,
            suffix="obds_procedures",
        )

        weitere_klassifikationen = self.data.view(
            "Observation",
            select=[
                {
                    "column": [
                        {
                            "path": "getResourceKey()",
                            "name": "observation_id",
                        },
                        {
                            "path": "subject.getReferenceKey()",
                            "name": "observation_patient_reference",
                        },
                        {
                            "path": "focus.first().getReferenceKey()",
                            "name": "observation_condition_reference",
                        },
                        {
                            "path": "meta.profile",
                            "name": "meta_profile",
                        },
                        {
                            "path": "effective.ofType(DateTime)",
                            "name": "effective_dateTime",
                        },
                        {
                            "path": "code.text",
                            "name": "code_text",
                        },
                        {
                            "path": "value.ofType(CodeableConcept).text",
                            "name": "value_text",
                        },
                    ],
                },
                {
                    "forEach": "value.ofType(CodeableConcept).coding",
                    "column": [
                        {"name": "value_system", "path": "system"},
                        {"name": "value_code", "path": "code"},
                    ],
                },
            ],
        )

        weitere_klassifikationen = weitere_klassifikationen.filter(
            F.col("meta_profile").isNotNull()
            & F.col("meta_profile").startswith(FHIR_PROFILE_WEITERE_KLASSIFIKATIONEN)
        ).drop("meta_profile")  # we don't need the profile after filtering

        weitere_klassifikationen = weitere_klassifikationen.join(
            aml_patient_references,
            weitere_klassifikationen.observation_patient_reference
            == conditions.condition_patient_reference,
            "inner",
        ).select(weitere_klassifikationen["*"])

        weitere_klassifikationen = weitere_klassifikationen.join(
            patients.select("patient_id", "patient_mrn"),
            weitere_klassifikationen.observation_patient_reference == patients.patient_id,
            "left",
        )

        weitere_klassifikationen.show()

        filtered_weitere_klassifikationen = weitere_klassifikationen.filter(
            F.col("observation_condition_reference").isin(aml_condition_ids)
        )

        save_final_df(
            filtered_weitere_klassifikationen,
            self.settings,
            suffix="obds_weitere_klassifikationen",
        )

        vitalstatus = vitalstatus_view(self.data)

        vitalstatus = vitalstatus.join(
            aml_patient_references,
            vitalstatus.observation_patient_reference == conditions.condition_patient_reference,
            "inner",
        ).select(vitalstatus["*"])

        vitalstatus = vitalstatus.join(
            patients.select("patient_id", "patient_mrn"),
            vitalstatus.observation_patient_reference == patients.patient_id,
            "left",
        )

        save_final_df(
            vitalstatus,
            self.settings,
            suffix="obds_vitalstatus",
        )

        genetic_variant = self.data.view(
            "Observation",
            select=[
                {
                    "column": [
                        {
                            "path": "getResourceKey()",
                            "name": "observation_id",
                        },
                        {
                            "path": "subject.getReferenceKey()",
                            "name": "observation_patient_reference",
                        },
                        {
                            "path": "focus.first().getReferenceKey()",
                            "name": "observation_condition_reference",
                        },
                        {
                            "path": "effective.ofType(dateTime)",
                            "name": "effective_dateTime",
                        },
                        {
                            "path": "interpretation.coding.where(system = "
                            + f"'{FHIR_CODE_SYSTEM_GENETISCHE_VARIANTE_AUSPRAEGUNG}').code",
                            "name": "genetic_variant_trait",
                        },
                        {
                            "path": "note.first().text",
                            "name": "genetic_variant_name",
                        },
                    ],
                }
            ],
            where=[
                {
                    "description": "Only genetic variant observations",
                    "path": f"code.coding.where(system='{FHIR_SYSTEM_LOINC}' and code='69548-6')"
                    + ".exists()",
                }
            ],
        )

        genetic_variant.show()

        genetic_variant = genetic_variant.join(
            aml_patient_references,
            genetic_variant.observation_patient_reference == conditions.condition_patient_reference,
            "inner",
        ).select(genetic_variant["*"])

        genetic_variant = genetic_variant.join(
            patients.select("patient_id", "patient_mrn"),
            genetic_variant.observation_patient_reference == patients.patient_id,
            "left",
        )

        logger.info(
            f"Found {genetic_variant.count()} genetische variante observations with AML patient "
            + "matches"
        )
        genetic_variant.show()

        save_final_df(
            genetic_variant,
            self.settings,
            suffix="obds_genetic_variant",
        )

    def de_identify(self):
        configured_key = self.settings.aml.crypto_hash_key
        if configured_key:
            if len(configured_key) < 32:
                raise ValueError("aml.crypto_hash_key must be at least 32 characters long")
            logger.info("De-identifying using the configured crypto hash key")
            CRYPTO_HASH_KEY = configured_key.encode("utf-8")
            # derive the day shift from the key so it is stable across runs as well
            day_shift_digest = hmac.new(CRYPTO_HASH_KEY, b"day-shift", hashlib.sha256).digest()
            DAY_SHIFT = int.from_bytes(day_shift_digest[:8], "big") % 61 - 30
        else:
            logger.info("No crypto hash key configured, generating a random one for this run")
            CRYPTO_HASH_KEY = secrets.token_bytes(256)
            DAY_SHIFT = secrets.randbelow(61) - 30

        def crypto_hash(s: str):
            if pd.isna(s):
                return pd.NA
            return hmac.new(CRYPTO_HASH_KEY, s.encode("utf-8"), hashlib.sha256).hexdigest()

        def crypto_hash_nullable(value):
            if pd.isna(value):
                return pd.NA
            return crypto_hash(str(value))

        export_time = datetime.datetime.now(datetime.UTC)

        de_identified_base_dir = Path(self.output_dir) / "de-identified"
        de_identified_dir = de_identified_base_dir / self.settings.location.lower()
        de_identified_dir.mkdir(parents=True, exist_ok=True)

        patients_with_diagnoses = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_patients.csv"),
            dtype={"patient_mrn": "string"},
        )
        # Ensure date columns are datetime even when parse_dates fails
        # (e.g. all-NA columns stay as string with pyarrow string storage)
        date_cols = [
            "diagnosis_onsetDateTime",
            "diagnosis_recordedDate",
            "deceased_dateTime",
            "birth_date",
            "last_follow_up_datetime",
        ]
        for col in date_cols:
            if col in patients_with_diagnoses.columns:
                patients_with_diagnoses[col] = pd.to_datetime(
                    patients_with_diagnoses[col], errors="coerce", utc=True, format="ISO8601"
                )

        patients_with_diagnoses["condition_id"] = patients_with_diagnoses["condition_id"].apply(
            lambda x: crypto_hash(x)
        )

        patients_with_diagnoses["birth_year"] = patients_with_diagnoses["birth_date"].dt.year

        patients_with_diagnoses = patients_with_diagnoses.drop(columns=["birth_date"])

        patients_with_diagnoses["condition_patient_reference"] = patients_with_diagnoses[
            "condition_patient_reference"
        ].apply(lambda x: crypto_hash(x))

        # Build a hash -> original patient_mrn lookup table before the column below gets
        # hashed in place. This is kept outside de_identified_dir/de_identified_base_dir so
        # it is never picked up by the zip step and never ships with the de-identified export.
        patient_mrn_lookup = patients_with_diagnoses[["patient_mrn"]].dropna().drop_duplicates()
        patient_mrn_lookup["patient_mrn_hash"] = patient_mrn_lookup["patient_mrn"].apply(
            crypto_hash_nullable
        )
        patient_mrn_lookup_dir = Path(self.output_dir) / "patient_mrn_lookup"
        patient_mrn_lookup_dir.mkdir(parents=True, exist_ok=True)
        patient_mrn_lookup.to_csv(
            patient_mrn_lookup_dir / f"{self.settings.location.lower()}_aml_patient_mrn_lookup.csv",
            index=False,
        )

        patients_with_diagnoses["patient_mrn"] = patients_with_diagnoses["patient_mrn"].apply(
            crypto_hash_nullable
        )

        columns_to_shift = [
            "diagnosis_onsetDateTime",
            "diagnosis_recordedDate",
            "deceased_dateTime",
        ]
        if "last_follow_up_datetime" in patients_with_diagnoses.columns:
            columns_to_shift.append("last_follow_up_datetime")
        for column in columns_to_shift:
            patients_with_diagnoses[column] = patients_with_diagnoses[column] + pd.to_timedelta(
                DAY_SHIFT, unit="D"
            )

        patients_with_diagnoses.to_csv(de_identified_dir / "aml_diagnoses.csv", index=False)

        # FHIR Conditions
        fhir_conditions = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_conditions.csv"),
            sep=",",
            dtype={"patient_mrn": str},
        )

        columns_to_hash = [
            "condition_id",
            "all_condition_patient_reference",
            "patient_mrn",
        ]

        for column in columns_to_hash:
            fhir_conditions[column] = fhir_conditions[column].apply(crypto_hash_nullable)

        date_cols = [
            "diagnosis_recordedDate",
            "diagnosis_onsetDateTime",
        ]
        for col in date_cols:
            if col in fhir_conditions.columns:
                fhir_conditions[col] = pd.to_datetime(
                    fhir_conditions[col], errors="coerce", utc=True, format="ISO8601"
                )
                fhir_conditions[col] = fhir_conditions[col] + pd.to_timedelta(DAY_SHIFT, unit="D")

        fhir_conditions.to_csv(de_identified_dir / "aml_fhir_conditions.csv", index=False)

        # FHIR Encounters
        fhir_encounters = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_encounters.csv"),
            sep=",",
            dtype={"patient_mrn": "string"},
        )

        columns_to_hash = [
            "encounter_id",
            "encounter_patient_reference",
            "patient_mrn",
        ]

        for column in columns_to_hash:
            fhir_encounters[column] = fhir_encounters[column].apply(crypto_hash_nullable)

        date_cols = [
            "enc_period_start",
            "enc_period_end",
        ]
        for col in date_cols:
            if col in fhir_encounters.columns:
                fhir_encounters[col] = pd.to_datetime(
                    fhir_encounters[col], errors="coerce", utc=True, format="ISO8601"
                )
                fhir_encounters[col] = fhir_encounters[col] + pd.to_timedelta(DAY_SHIFT, unit="D")

        fhir_encounters.to_csv(de_identified_dir / "aml_fhir_encounters.csv", index=False)

        logger.info(
            "checking for genotypes, karyotypes and eln risk files to de-identify: "
            + f"{self.settings.aml.genes_file} and {self.settings.aml.karyotypes_file}"
        )

        # genotypes
        if os.path.exists(self.settings.aml.genes_file) or self.settings.aml.genes_file.startswith(
            "s3://"
        ):
            logger.info(
                f"De-identify: {self.settings.aml.genes_file} with "
                + f"sep={self.settings.aml.gene_karyotype_eln_csv_sep}"
            )

            genes_df = pd.read_csv(
                self.settings.aml.genes_file,
                sep=self.settings.aml.gene_karyotype_eln_csv_sep,
                dtype={
                    "patient_mrn": "string",
                },
            )

            genes_df["patient_mrn"] = _clean_patient_mrn_series(genes_df["patient_mrn"])

            columns_to_hash = [
                "patient_mrn",
            ]

            for column in columns_to_hash:
                genes_df[column] = genes_df[column].apply(crypto_hash_nullable)

            date_cols = [
                "document_date",
                "date",
            ]
            for col in date_cols:
                if col in genes_df.columns:
                    genes_df[col] = pd.to_datetime(
                        genes_df[col], errors="coerce", utc=True, format="ISO8601"
                    )
                    genes_df[col] = genes_df[col] + pd.to_timedelta(DAY_SHIFT, unit="D")

            genes_df = genes_df.drop(columns=["account_id"], errors="ignore")

            genes_df.to_csv(de_identified_dir / "aml_genes.csv", index=False)

        # karyotype
        if os.path.exists(
            self.settings.aml.karyotypes_file
        ) or self.settings.aml.karyotypes_file.startswith("s3://"):
            logger.info(
                f"De-identify: {self.settings.aml.karyotypes_file} with "
                + f"sep={self.settings.aml.gene_karyotype_eln_csv_sep}"
            )

            karyotypes_df = pd.read_csv(
                self.settings.aml.karyotypes_file,
                sep=self.settings.aml.gene_karyotype_eln_csv_sep,
                dtype={
                    "patient_mrn": "string",
                },
            )

            karyotypes_df["patient_mrn"] = _clean_patient_mrn_series(karyotypes_df["patient_mrn"])

            columns_to_hash = [
                "patient_mrn",
            ]

            for column in columns_to_hash:
                karyotypes_df[column] = karyotypes_df[column].apply(crypto_hash_nullable)

            date_cols = [
                "document_date",
                "date",
            ]
            for col in date_cols:
                if col in karyotypes_df.columns:
                    karyotypes_df[col] = pd.to_datetime(
                        karyotypes_df[col], errors="coerce", utc=True, format="ISO8601"
                    )
                    karyotypes_df[col] = karyotypes_df[col] + pd.to_timedelta(DAY_SHIFT, unit="D")

            karyotypes_df = karyotypes_df.drop(columns=["account_id"], errors="ignore")

            karyotypes_df.to_csv(de_identified_dir / "aml_karyotypes.csv", index=False)

        # ELN risk
        if os.path.exists(
            self.settings.aml.eln_risk_file
        ) or self.settings.aml.eln_risk_file.startswith("s3://"):
            logger.info(
                f"De-identify: {self.settings.aml.eln_risk_file} with "
                + f"sep={self.settings.aml.gene_karyotype_eln_csv_sep}"
            )

            eln_risk_df = pd.read_csv(
                self.settings.aml.eln_risk_file,
                sep=self.settings.aml.gene_karyotype_eln_csv_sep,
                dtype={
                    "patient_mrn": "string",
                },
            )

            eln_risk_df["patient_mrn"] = _clean_patient_mrn_series(eln_risk_df["patient_mrn"])

            columns_to_hash = [
                "patient_mrn",
            ]

            for column in columns_to_hash:
                eln_risk_df[column] = eln_risk_df[column].apply(crypto_hash_nullable)

            date_cols = [
                "document_date",
                "date",
            ]
            for col in date_cols:
                if col in eln_risk_df.columns:
                    eln_risk_df[col] = pd.to_datetime(
                        eln_risk_df[col], errors="coerce", utc=True, format="ISO8601"
                    )
                    eln_risk_df[col] = eln_risk_df[col] + pd.to_timedelta(DAY_SHIFT, unit="D")

            eln_risk_df = eln_risk_df.drop(columns=["account_id"], errors="ignore")

            eln_risk_df.to_csv(de_identified_dir / "aml_eln_risk.csv", index=False)

        # Zenzy
        if os.path.exists(
            self.settings.aml.csv_input_file
        ) or self.settings.aml.csv_input_file.startswith("s3://"):
            zenzy_df = pd.read_csv(
                self.settings.aml.csv_input_file,
                sep=";",
                dtype={
                    "patient_mrn": "string",
                    self.settings.aml.csv_patient_column: "string",
                },
            )

            zenzy_df = zenzy_df[
                zenzy_df[self.settings.aml.csv_patient_column] != "*** VALUE NOT FOUND ***"
            ]

            if "Retoure" not in zenzy_df.columns:
                logger.warning(
                    "Retoure column not found in Zenzy input data. "
                    + "Setting default Retoure to 'FALSCH' for all records"
                )
                zenzy_df["Retoure"] = "FALSCH"

            if "Applikationsart" not in zenzy_df.columns:
                logger.warning(
                    "Applikationsart column not found in Zenzy input data. "
                    + "Setting default Applikationsart to 'NA' for all records"
                )
                zenzy_df["Applikationsart"] = pd.NA

            if "Zeit" not in zenzy_df.columns:
                logger.warning(
                    "Zeit column not found in Zenzy input data. "
                    + "Setting default time to 08:00 for all records"
                )
                zenzy_df["Zeit"] = "08:00"

            if "Therapieprotokoll" not in zenzy_df.columns:
                logger.warning(
                    "Therapieprotokoll column not found in Zenzy input data. "
                    + "Setting default Therapieprotokoll to 'NA' for all records"
                )
                zenzy_df["Therapieprotokoll"] = pd.NA

            if "Herstellungs-ID" not in zenzy_df.columns:
                logger.warning(
                    "Herstellungs-ID column not found in Zenzy input data. "
                    + "Setting default Herstellungs-ID for all records to the row index"
                )
                zenzy_df["Herstellungs-ID"] = zenzy_df.index

            zenzy_df["Applikationszeitpunkt"] = pd.to_datetime(
                zenzy_df["Datum"] + " " + zenzy_df["Zeit"], format="%d.%m.%Y %H:%M", errors="raise"
            )

            zenzy_df["Applikationszeitpunkt"] = zenzy_df["Applikationszeitpunkt"].dt.tz_localize(
                "Europe/Berlin", ambiguous="NaT", nonexistent="shift_forward"
            )

            zenzy_df["label"] = (
                "Wirkstoff: "
                + zenzy_df["Wirkstoff"].astype(str)
                + " ("
                + "Dosis: "
                + zenzy_df["Dosis"].astype(str)
                + ") "
                + "Protokoll: "
                + zenzy_df["Therapieprotokoll"].astype(str)
                + " "
                + "Applikationsart: "
                + zenzy_df["Applikationsart"].astype(str)
                + " "
                + "Retoure?: "
                + zenzy_df["Retoure"].astype(str)
            )

            zenzy_df["Applikationszeitpunkt"] = zenzy_df["Applikationszeitpunkt"] + pd.to_timedelta(
                DAY_SHIFT, unit="D"
            )

            zenzy_df["Herstellungs-ID"] = zenzy_df["Herstellungs-ID"].apply(crypto_hash_nullable)

            zenzy_df["patient_mrn"] = zenzy_df[self.settings.aml.csv_patient_column].apply(
                crypto_hash_nullable
            )

            if "Datum" not in zenzy_df.columns:
                zenzy_df["Datum"] = pd.NaT
            if "Zeit" not in zenzy_df.columns:
                zenzy_df["Zeit"] = pd.NaT
            if "Herstellungsdatum" not in zenzy_df.columns:
                zenzy_df["Herstellungsdatum"] = pd.NaT
            if "Herstellungszeit" not in zenzy_df.columns:
                zenzy_df["Herstellungszeit"] = pd.NaT

            zenzy_df = zenzy_df.drop(
                columns=[
                    self.settings.aml.csv_patient_column,
                    "Datum",
                    "Zeit",
                    "Herstellungsdatum",
                    "Herstellungszeit",
                ],
                inplace=False,
            )

            # drop the default column raw pat id column if still present
            # happens if during pseudonymization, both columns remained
            zenzy_df = zenzy_df.drop(
                columns=["KIS-Patienten-ID"],
                inplace=False,
                errors="ignore",
            )

            zenzy_df.to_csv(de_identified_dir / "aml_zenzy.csv", index=False)

        # FHIR Medikation Statements, Requests, Administrations
        fhir_medikation = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_med_reqs_stats_admins.csv"),
            sep=",",
            dtype={"patient_mrn": "string"},
        )

        columns_to_hash = [
            "id",
            "patient_reference",
            "patient_mrn",
            "medication_reference",
        ]

        for column in columns_to_hash:
            fhir_medikation[column] = fhir_medikation[column].apply(crypto_hash_nullable)

        date_cols = [
            "datetime",
            "period_end",
        ]
        for col in date_cols:
            if col in fhir_medikation.columns:
                fhir_medikation[col] = pd.to_datetime(
                    fhir_medikation[col], errors="coerce", utc=True, format="ISO8601"
                )
                fhir_medikation[col] = fhir_medikation[col] + pd.to_timedelta(DAY_SHIFT, unit="D")

        fhir_medikation.to_csv(de_identified_dir / "aml_fhir_medication.csv", index=False)

        # referenced Medications for MedicationStatements, MedicationRequests,
        # MedicationAdministrations
        fhir_all_medication = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_meds.csv"),
            sep=",",
        )

        columns_to_hash = [
            "medication_id",
        ]

        for column in columns_to_hash:
            fhir_all_medication[column] = fhir_all_medication[column].apply(crypto_hash_nullable)

        fhir_all_medication.to_csv(de_identified_dir / "aml_all_meds.csv", index=False)

        # FHIR Procedure
        fhir_procedures = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_procedures.csv"),
            sep=",",
            dtype={"patient_mrn": "string"},
        )

        columns_to_hash = [
            "procedure_id",
            "procedure_patient_reference",
            "patient_mrn",
        ]

        for column in columns_to_hash:
            fhir_procedures[column] = fhir_procedures[column].apply(crypto_hash_nullable)

        columns_to_shift = ["timestamp"]
        for column in columns_to_shift:
            fhir_procedures[column] = pd.to_datetime(
                fhir_procedures[column], errors="coerce", utc=True, format="ISO8601"
            )
            fhir_procedures[column] = fhir_procedures[column] + pd.to_timedelta(DAY_SHIFT, unit="D")

        fhir_procedures.to_csv(de_identified_dir / "aml_fhir_procedures.csv", index=False)

        unmapped_procedure_ops_codes_path = os.path.join(
            self.output_dir, "aml_unmapped_procedure_ops_codes.csv"
        )

        if os.path.exists(unmapped_procedure_ops_codes_path):
            shutil.copy2(
                unmapped_procedure_ops_codes_path,
                de_identified_dir / "aml_unmapped_procedure_ops_codes.csv",
            )

        # weitere klassifikation
        obds_weitere_klassifikationen = pd.read_csv(
            os.path.join(self.output_dir, "df_obds_weitere_klassifikationen.csv"),
            sep=";",
            dtype={"patient_mrn": "string"},
        )
        obds_weitere_klassifikationen["effective_dateTime"] = pd.to_datetime(
            obds_weitere_klassifikationen["effective_dateTime"], errors="raise", format="ISO8601"
        )

        columns_to_hash = [
            "observation_id",
            "observation_patient_reference",
            "observation_condition_reference",
            "patient_mrn",
            "patient_id",
        ]

        for column in columns_to_hash:
            obds_weitere_klassifikationen[column] = obds_weitere_klassifikationen[column].apply(
                crypto_hash_nullable
            )

        columns_to_shift = ["effective_dateTime"]
        for column in columns_to_shift:
            obds_weitere_klassifikationen[column] = obds_weitere_klassifikationen[
                column
            ] + pd.to_timedelta(DAY_SHIFT, unit="D")

        obds_weitere_klassifikationen.to_csv(
            de_identified_dir / "aml_obds_weitere_klassifikationen.csv", index=False
        )

        # ECOG
        obds_ecog = pd.read_csv(
            os.path.join(self.output_dir, "df_obds_ecog_statuses.csv"),
            sep=";",
            dtype={"patient_mrn": "string"},
        )
        obds_ecog["effective_dateTime"] = pd.to_datetime(
            obds_ecog["effective_dateTime"], errors="raise", format="ISO8601"
        )

        columns_to_hash = [
            "observation_id",
            "observation_patient_reference",
            "patient_mrn",
            "patient_id",
        ]

        for column in columns_to_hash:
            obds_ecog[column] = obds_ecog[column].apply(crypto_hash_nullable)

        columns_to_shift = ["effective_dateTime"]
        for column in columns_to_shift:
            obds_ecog[column] = obds_ecog[column] + pd.to_timedelta(DAY_SHIFT, unit="D")

        obds_ecog.to_csv(de_identified_dir / "aml_obds_ecog.csv", index=False)

        # Progress
        obds_progressions = pd.read_csv(
            os.path.join(self.output_dir, "df_obds_progressions.csv"),
            sep=";",
            dtype={"patient_mrn": "string"},
        )
        obds_progressions["effective_dateTime"] = pd.to_datetime(
            obds_progressions["effective_dateTime"], errors="raise", format="ISO8601"
        )

        columns_to_hash = [
            "observation_id",
            "observation_patient_reference",
            "patient_mrn",
            "patient_id",
        ]

        for column in columns_to_hash:
            obds_progressions[column] = obds_progressions[column].apply(crypto_hash_nullable)

        columns_to_shift = ["effective_dateTime"]
        for column in columns_to_shift:
            obds_progressions[column] = obds_progressions[column] + pd.to_timedelta(
                DAY_SHIFT, unit="D"
            )

        obds_progressions.to_csv(de_identified_dir / "aml_obds_progressions.csv", index=False)

        # obds conditions
        obds_conditions = pd.read_csv(
            os.path.join(self.output_dir, "df_obds_conditions.csv"),
            sep=";",
            dtype={"patient_mrn": "string"},
        )

        obds_all_conditions = pd.read_csv(
            os.path.join(self.output_dir, "df_obds_all_conditions.csv"),
            sep=";",
            dtype={"patient_mrn": str},
        )

        columns_to_hash = [
            "condition_id",
            "condition_patient_reference",
            "patient_mrn",
            "patient_id",
        ]

        for column in columns_to_hash:
            obds_conditions[column] = obds_conditions[column].apply(crypto_hash_nullable)
            obds_all_conditions[column] = obds_all_conditions[column].apply(crypto_hash_nullable)

        columns_to_shift = [
            "diagnosis_recordedDate",
            "diagnosis_onsetDateTime",
            "diagnosis_assertedDateTime",
        ]
        for column in columns_to_shift:
            obds_conditions[column] = pd.to_datetime(
                obds_conditions[column], errors="raise", format="ISO8601"
            )
            obds_conditions[column] = obds_conditions[column] + pd.to_timedelta(DAY_SHIFT, unit="D")

            obds_all_conditions[column] = pd.to_datetime(
                obds_all_conditions[column], errors="raise", format="ISO8601"
            )
            obds_all_conditions[column] = obds_all_conditions[column] + pd.to_timedelta(
                DAY_SHIFT, unit="D"
            )

        obds_conditions.to_csv(de_identified_dir / "aml_obds_diagnoses.csv", index=False)
        obds_all_conditions.to_csv(de_identified_dir / "aml_obds_all_diagnoses.csv", index=False)

        # obds systemtherapien
        obds_systemtherapien = pd.read_csv(
            os.path.join(self.output_dir, "df_obds_systemtherapien.csv"),
            sep=";",
            dtype={"patient_mrn": "string"},
        )
        obds_systemtherapien["medication_start_date"] = pd.to_datetime(
            obds_systemtherapien["medication_start_date"], errors="raise", format="ISO8601"
        )

        columns_to_hash = [
            "medication_statement_id",
            "patient_reference",
            "condition_id",
            "patient_mrn",
            "patient_id",
        ]

        for column in columns_to_hash:
            obds_systemtherapien[column] = obds_systemtherapien[column].apply(crypto_hash_nullable)

        columns_to_shift = ["medication_start_date"]
        for column in columns_to_shift:
            obds_systemtherapien[column] = obds_systemtherapien[column] + pd.to_timedelta(
                DAY_SHIFT, unit="D"
            )

        obds_systemtherapien.to_csv(de_identified_dir / "aml_obds_systemtherapien.csv", index=False)

        # obds procedures
        obds_procedures = pd.read_csv(
            os.path.join(self.output_dir, "df_obds_procedures.csv"),
            sep=";",
            dtype={"patient_mrn": "string"},
        )

        columns_to_hash = [
            "procedure_id",
            "procedure_patient_reference",
            "procedure_condition_reference",
            "patient_mrn",
            "patient_id",
        ]

        for column in columns_to_hash:
            obds_procedures[column] = obds_procedures[column].apply(crypto_hash_nullable)

        columns_to_shift = ["performed_period_start", "performed_period_end"]
        for column in columns_to_shift:
            obds_procedures[column] = pd.to_datetime(
                obds_procedures[column], errors="raise", format="ISO8601"
            )
            obds_procedures[column] = obds_procedures[column] + pd.to_timedelta(DAY_SHIFT, unit="D")

        obds_procedures.to_csv(de_identified_dir / "aml_obds_procedures.csv", index=False)

        # obds genetics
        obds_genetic_variant = pd.read_csv(
            os.path.join(self.output_dir, "df_obds_genetic_variant.csv"),
            sep=";",
            dtype={"patient_mrn": "string"},
        )

        columns_to_hash = [
            "observation_id",
            "observation_patient_reference",
            "observation_condition_reference",
            "patient_mrn",
            "patient_id",
        ]

        for column in columns_to_hash:
            obds_genetic_variant[column] = obds_genetic_variant[column].apply(crypto_hash_nullable)

        columns_to_shift = ["effective_dateTime"]
        for column in columns_to_shift:
            obds_genetic_variant[column] = pd.to_datetime(
                obds_genetic_variant[column], errors="raise", format="ISO8601"
            )
            obds_genetic_variant[column] = obds_genetic_variant[column] + pd.to_timedelta(
                DAY_SHIFT, unit="D"
            )

        obds_genetic_variant.to_csv(de_identified_dir / "aml_obds_genetic_variant.csv", index=False)

        # SAP Medikation
        sap_medication_path = self.settings.aml.extra_medication_file
        if sap_medication_path and (
            os.path.exists(sap_medication_path)
            or self.settings.aml.csv_input_file.startswith("s3://")
        ):
            sap_medikation = pd.read_csv(
                sap_medication_path,
                sep=";",
                dtype={"patient_mrn": "string"},
            ).drop(columns=["FALL_ID", "TEILFALL_ID"], errors="ignore")

            sap_medikation["REZEPT_DATUM"] = pd.to_datetime(
                sap_medikation["REZEPT_DATUM"], format="mixed", dayfirst=True, errors="coerce"
            )

            if "AUFNAHME_DATUM" not in sap_medikation.columns:
                logger.warning(
                    "AUFNAHME_DATUM column not found in SAP medication data. "
                    + "Setting default AUFNAHME_DATUM to 'NA' for all records"
                )
                sap_medikation["AUFNAHME_DATUM"] = pd.NaT

            sap_medikation["AUFNAHME_DATUM"] = pd.to_datetime(
                sap_medikation["AUFNAHME_DATUM"], format="%Y-%m-%d", errors="coerce"
            )

            if "REZEPT_ID" not in sap_medikation.columns:
                logger.warning(
                    "REZEPT_ID column not found in SAP medication data. "
                    + "Setting default REZEPT_ID for all records to the row index"
                )
                sap_medikation["REZEPT_ID"] = sap_medikation.index

            columns_to_hash = [
                "REZEPT_ID",
                "patient_mrn",
            ]
            for column in columns_to_hash:
                sap_medikation[column] = sap_medikation[column].apply(crypto_hash_nullable)

            columns_to_shift = ["REZEPT_DATUM", "AUFNAHME_DATUM"]
            for column in columns_to_shift:
                sap_medikation[column] = sap_medikation[column] + pd.to_timedelta(
                    DAY_SHIFT, unit="D"
                )

            sap_medikation.to_csv(de_identified_dir / "aml_sap_medication.csv", index=False)

        # Lab data
        # simply copy the summary counts
        lab_counts_path = os.path.join(self.output_dir, "aml_labs_counts.csv")
        shutil.copy2(lab_counts_path, de_identified_dir / "aml_labs_counts.csv")

        # de-identify the other lab data
        lab_data = pd.read_csv(
            os.path.join(self.output_dir, "aml_all_labs.csv"),
            sep=",",
            dtype={"patient_mrn": "string", **_LAB_CODE_COLUMN_DTYPES},
        )
        lab_data["lab_dateTime"] = pd.to_datetime(
            lab_data["lab_dateTime"], errors="coerce", format="ISO8601"
        )

        columns_to_hash = ["observation_id", "observation_patient_reference", "patient_mrn"]

        for column in columns_to_hash:
            lab_data[column] = lab_data[column].apply(crypto_hash_nullable)

        columns_to_shift = ["lab_dateTime"]
        for column in columns_to_shift:
            lab_data[column] = lab_data[column] + pd.to_timedelta(DAY_SHIFT, unit="D")

        lab_data.to_csv(de_identified_dir / "aml_all_labs.csv", index=False)

        write_export_metadata(de_identified_dir, self.settings, export_time)

        date_prefix = export_time.astimezone().strftime("%Y-%m-%d")
        zip_path = (
            Path(self.output_dir)
            / f"{date_prefix}-{self.settings.location.lower()}-aml-de-identified.zip"
        )

        with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as zipf:
            for file_path in de_identified_base_dir.rglob("*"):
                if file_path.is_file():
                    # Preserve relative paths inside the zip
                    zipf.write(file_path, file_path.relative_to(de_identified_base_dir))
