"""Generate synthetic FHIR data for testing and benchmarking the AML extraction (aml.py).

All data is random and does not describe real people. The generator writes:

- ``bundles/*.json``: one FHIR transaction bundle per patient (plus one for the shared
  Medication resources). Every resource has a fixed id and is written with PUT, so the same
  bundles can be uploaded to a FHIR server (used by ``extract_patients``/``extract_meds``) and
  read by Pathling via ``FHIR_BUNDLES_PATH`` (used by ``extract_from_obds``).
- ``zenzy.csv``, ``sap_medication.csv``, ``genes.csv``, ``karyotypes.csv`` and
  ``eln_risk.csv``: the CSV side inputs read by ``join_with_drug_data`` and ``de_identify``.

Per AML patient this creates: the Patient, one or two AML Conditions (oBDS profile), other
Conditions, Encounters, laboratory Observations, Procedures, MedicationRequests/-Statements/
-Administrations referencing shared Medications, and the oBDS Observations, Procedures and
MedicationStatements (death, vital status, ECOG, progression, further classifications,
genetic variants, systemic therapies). A share of non-AML patients is added as noise.

The data deliberately contains the edge cases aml.py has to handle: zero-padded and missing
MRNs, numeric-looking lab codes, labs without LOINC code (fallback code system), coded lab
values with and without SNOMED CT coding, effective[x] as dateTime, Period or only ``issued``,
summer/winter time offsets, OPS codes missing from the OPS catalogue, etc.

Usage:
    python tests/aml/generate_dummy_data.py --out /tmp/aml-data --patients 500
    python tests/aml/generate_dummy_data.py --out /tmp/aml-data --upload http://localhost:8083/fhir
"""

import argparse
import csv
import datetime
import json
import random
import sys
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from zoneinfo import ZoneInfo

PATIENT_IDENTIFIER_SYSTEM = "https://dummy.example.org/fhir/sid/patienten-id"
LAB_FALLBACK_CODE_SYSTEM = "https://dummy.example.org/fhir/CodeSystem/lab-local"

ICD10 = "http://fhir.de/CodeSystem/bfarm/icd-10-gm"
LOINC = "http://loinc.org"
SNOMED = "http://snomed.info/sct"
OPS = "http://fhir.de/CodeSystem/bfarm/ops"
ATC = "http://fhir.de/CodeSystem/bfarm/atc"
PZN = "http://fhir.de/CodeSystem/ifa/pzn"
EDQM = "http://standardterms.edqm.eu"
ACT_CODE = "http://terminology.hl7.org/CodeSystem/v3-ActCode"
OBS_CATEGORY = "http://terminology.hl7.org/CodeSystem/observation-category"
UCUM = "http://unitsofmeasure.org"
ASSERTED_DATE = "http://hl7.org/fhir/StructureDefinition/condition-assertedDate"

ONKO = "https://www.medizininformatik-initiative.de/fhir/ext/modul-onko"
CS_TOD = f"{ONKO}/CodeSystem/mii-cs-onko-tod"
CS_ECOG = f"{ONKO}/CodeSystem/mii-cs-onko-allgemeiner-leistungszustand-ecog"
CS_VERLAUF = f"{ONKO}/CodeSystem/mii-cs-onko-verlauf-gesamtbeurteilung"
CS_BODYSITE = f"{ONKO}/CodeSystem/mii-cs-onko-strahlentherapie-zielgebiet"
CS_GEN_VAR = f"{ONKO}/CodeSystem/mii-cs-onko-genetische-variante-auspraegung"
PR_DIAGNOSE = f"{ONKO}/StructureDefinition/mii-pr-onko-diagnose-primaertumor"
PR_TOD = f"{ONKO}/StructureDefinition/mii-pr-onko-tod"
PR_ECOG = f"{ONKO}/StructureDefinition/mii-pr-onko-allgemeiner-leistungszustand-ecog"
PR_VERLAUF = f"{ONKO}/StructureDefinition/mii-pr-onko-verlauf"
PR_WEITERE_KLASS = f"{ONKO}/StructureDefinition/mii-pr-onko-weitere-klassifikationen"
PR_GEN_VAR = f"{ONKO}/StructureDefinition/mii-pr-onko-genetische-variante"
PR_SYST = f"{ONKO}/StructureDefinition/mii-pr-onko-systemische-therapie"
PR_SYST_MED = f"{ONKO}/StructureDefinition/mii-pr-onko-systemische-therapie-medikation"
PR_ST = f"{ONKO}/StructureDefinition/mii-pr-onko-strahlentherapie"
PR_VITALSTATUS = (
    "https://www.medizininformatik-initiative.de/fhir/core/modul-person/"
    + "StructureDefinition/Vitalstatus"
)
CS_VITALSTATUS = (
    "https://www.medizininformatik-initiative.de/fhir/core/modul-person/CodeSystem/Vitalstatus"
)

BERLIN = ZoneInfo("Europe/Berlin")

AML_ICD_CODES = ["C92.00", "C92.01", "C92.0", "C92.02", "C92.40", "C92.50", "C92.60", "C92.80"]
OTHER_CANCER_ICD_CODES = ["C50.9", "C61", "C34.1", "C18.7", "C91.10"]
OTHER_ICD_CODES = [
    ("D61.10", "Aplastische Anaemie infolge zytostatischer Therapie"),
    ("D70.10", "Agranulozytose nach Zytostatikatherapie"),
    ("J18.9", "Pneumonie, nicht naeher bezeichnet"),
    ("B37.0", "Candida-Stomatitis"),
    ("I10.00", "Benigne essentielle Hypertonie"),
    ("E11.90", "Diabetes mellitus, Typ 2"),
    ("N17.9", "Akutes Nierenversagen"),
    ("A41.9", "Sepsis, nicht naeher bezeichnet"),
    ("R50.88", "Sonstiges naeher bezeichnetes Fieber"),
    ("D69.58", "Sonstige sekundaere Thrombozytopenie"),
    ("Z51.1", "Chemotherapiesitzung wegen boesartiger Neubildung"),
]

# (loinc, display, local code, ucum unit, mean, sd, decimals)
LABS = [
    ("6690-2", "Leukocytes [#/volume] in Blood by Automated count", "LEUK", "10*3/uL", 8, 12, 2),
    ("718-7", "Hemoglobin [Mass/volume] in Blood", "HB", "g/dL", 10.5, 2, 1),
    ("777-3", "Platelets [#/volume] in Blood by Automated count", "THRO", "10*3/uL", 120, 80, 0),
    ("751-8", "Neutrophils [#/volume] in Blood by Automated count", "NEUT", "10*3/uL", 3, 2, 2),
    ("709-8", "Blasts/100 leukocytes in Blood by Manual count", "BLAST", "%", 15, 20, 1),
    ("2532-0", "Lactate dehydrogenase [Enzymatic activity/volume]", "LDH", "U/L", 300, 150, 0),
    ("2160-0", "Creatinine [Mass/volume] in Serum or Plasma", "6154", "mg/dL", 1, 0.4, 2),
    ("1988-5", "C reactive protein [Mass/volume] in Serum or Plasma", "CRP", "mg/L", 25, 40, 1),
    ("3084-1", "Urate [Mass/volume] in Serum or Plasma", "HRS", "mg/dL", 5.5, 1.5, 1),
    ("1920-8", "Aspartate aminotransferase [Enzymatic activity/volume]", "GOT", "U/L", 30, 15, 0),
]
# qualitative labs with a coded result: (loinc, display, local code)
CODED_LABS = [
    ("72518-4", "FLT3 gene mutations found [Identifier] in Blood", "FLT3"),
    ("21667-1", "NPM1 gene mutations found [Identifier]", "NPM1"),
]
SNOMED_RESULTS = [("10828004", "Positive"), ("260385009", "Negative")]
LOCAL_RESULTS = [("POS", "positiv"), ("NEG", "negativ"), ("NB", "nicht beurteilbar")]

# OPS codes; the last ones are not in the OPS catalogue
PROCEDURE_OPS_CODES = [
    "8-544",
    "8-543.33",
    "8-543.22",
    "8-800.c0",
    "8-800.g1",
    "1-424",
    "8-542.11",
    "5-410.10",
    "8-805.00",
    "8-98g.11",
    "9-999.99",
    "8-54X.YZ",
]

# (id, atc, display, pzn, edqm form code, edqm form display)
MEDICATIONS = [
    ("med-cytarabin", "L01BC01", "Cytarabin", "01234567", "11210000", "Solution for injection"),
    ("med-daunorubicin", "L01DB02", "Daunorubicin", "02345678", "11205000", "Powder"),
    ("med-idarubicin", "L01DB06", "Idarubicin", None, "11205000", "Powder"),
    ("med-midostaurin", "L01EX10", "Midostaurin", "03456789", "10210000", "Capsule, soft"),
    ("med-venetoclax", "L01XX52", "Venetoclax", "04567890", "10221000", "Film-coated tablet"),
    ("med-azacitidin", "L01BC07", "Azacitidin", "05678901", "11201000", "Suspension"),
    ("med-gilteritinib", "L01EX13", "Gilteritinib", None, "10221000", "Film-coated tablet"),
    ("med-allopurinol", "M04AA01", "Allopurinol", "06789012", "10219000", "Tablet"),
    ("med-ondansetron", "A04AA01", "Ondansetron", "07890123", "11210000", "Solution"),
    ("med-posaconazol", "J02AC04", "Posaconazol", "08901234", "10225000", "Tablet"),
    ("med-aciclovir", "J05AB01", "Aciclovir", None, "10219000", "Tablet"),
    ("med-pantoprazol", "A02BC02", "Pantoprazol", "09012345", "10225000", "Tablet"),
    ("med-metamizol", "N02BB02", "Metamizol", "00123456", "11210000", "Solution"),
    # no ATC code, only text / ingredients
    ("med-ara-c-ff", None, "Ara-C Fertigspritze", None, None, None),
    ("med-7plus3", None, "7+3 Schema", None, None, None),
]
ROUTES = [
    ("47625008", "Intravenous route", "20045000", "Intravenous use"),
    ("26643006", "Oral route", "20053000", "Oral use"),
    ("34206005", "Subcutaneous route", "20066000", "Subcutaneous use"),
]

PROTOCOLS = ["7+3", "HiDAC", "Aza/Ven", "FLAG-Ida", "CPX-351"]


def ref(resource_type: str, resource_id: str) -> dict:
    return {"reference": f"{resource_type}/{resource_id}"}


def coding(system: str, code: str, display: str | None = None, version=None) -> dict:
    c = {"system": system, "code": code}
    if version:
        c["version"] = version
    if display:
        c["display"] = display
    return c


class Generator:
    def __init__(self, seed: int, labs_per_patient: int, start: datetime.date):
        self.rng = random.Random(seed)
        self.labs_per_patient = labs_per_patient
        self.start = start

    # -- helpers -------------------------------------------------------------------------

    def local_datetime(self, day: datetime.date) -> datetime.datetime:
        r = self.rng
        dt = datetime.datetime.combine(day, datetime.time(r.randint(6, 20), r.randint(0, 59)))
        return dt.replace(tzinfo=BERLIN)

    def fhir_datetime(self, dt: datetime.datetime) -> str:
        """Most timestamps carry the local offset (+01:00/+02:00), some are UTC ("Z")."""
        r = self.rng.random()
        if r < 0.1:
            return dt.astimezone(datetime.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        if r < 0.15:
            # with fractional seconds
            return dt.isoformat(timespec="milliseconds")
        return dt.isoformat(timespec="seconds")

    def day_after(self, day: datetime.date, max_days: int) -> datetime.date:
        return day + datetime.timedelta(days=self.rng.randint(0, max_days))

    # -- patient -------------------------------------------------------------------------

    def patient(self, index: int, aml: bool) -> tuple[list[dict], dict]:
        r = self.rng
        pid = f"{'aml' if aml else 'other'}-pat-{index:05d}"
        # MRNs: mostly plain numbers, some zero-padded, a few patients without MRN
        mrn_kind = r.random()
        if mrn_kind < 0.03:
            mrn = None
        elif mrn_kind < 0.13:
            mrn = f"00{r.randint(10000, 99999)}"
        else:
            mrn = str(1_000_000 + index * 7 + r.randint(0, 6))

        birth = datetime.date(r.randint(1935, 2000), r.randint(1, 12), r.randint(1, 28))
        diagnosis_day = self.start + datetime.timedelta(days=r.randint(0, 6 * 365))
        observation_end = diagnosis_day + datetime.timedelta(days=r.randint(30, 3 * 365))

        deceased_day = None
        patient = {
            "resourceType": "Patient",
            "id": pid,
            "gender": r.choice(["male", "female", "female", "male", "other", "unknown"]),
            "birthDate": birth.isoformat(),
        }
        if mrn is not None:
            patient["identifier"] = [
                {"system": PATIENT_IDENTIFIER_SYSTEM, "value": mrn},
                {"system": "https://dummy.example.org/fhir/sid/other-id", "value": f"X{index}"},
            ]
        death_kind = r.random()
        if death_kind < 0.25:
            deceased_day = observation_end
            patient["deceasedDateTime"] = deceased_day.isoformat()
        elif death_kind < 0.30:
            deceased_day = observation_end
            patient["deceasedBoolean"] = True
        elif death_kind < 0.6:
            patient["deceasedBoolean"] = False

        ctx = {
            "pid": pid,
            "mrn": mrn,
            "aml": aml,
            "diagnosis_day": diagnosis_day,
            "end": observation_end,
            "deceased_day": deceased_day,
        }
        resources = [patient]
        resources += self.diagnoses(ctx)
        encounters = self.encounters(ctx)
        resources += encounters
        ctx["encounter_ids"] = [e["id"] for e in encounters]
        resources += self.other_conditions(ctx)
        if aml:
            resources += self.labs(ctx)
            resources += self.procedures(ctx)
            resources += self.medication_usage(ctx)
            resources += self.obds(ctx)
        else:
            # a few labs and a death observation for non-AML patients, which must be ignored
            resources += self.labs(ctx, n=5)
            resources += self.obds_death(ctx)
        return resources, ctx

    def diagnoses(self, ctx: dict) -> list[dict]:
        r = self.rng
        codes = [r.choice(AML_ICD_CODES)] if ctx["aml"] else [r.choice(OTHER_CANCER_ICD_CODES)]
        if ctx["aml"] and r.random() < 0.1:
            # relapse documented as a second diagnosis
            codes.append("C92.01")
        conditions = []
        for i, code in enumerate(codes):
            day = ctx["diagnosis_day"] + datetime.timedelta(days=i * r.randint(200, 500))
            cond = {
                "resourceType": "Condition",
                "id": f"{ctx['pid']}-dx-{i}",
                "meta": {"profile": [PR_DIAGNOSE]},
                "extension": [{"url": ASSERTED_DATE, "valueDateTime": day.isoformat()}],
                "clinicalStatus": {
                    "coding": [
                        coding("http://terminology.hl7.org/CodeSystem/condition-clinical", "active")
                    ]
                },
                "code": {"coding": [coding(ICD10, code, version="2024")]},
                "subject": ref("Patient", ctx["pid"]),
                "recordedDate": self.fhir_datetime(self.local_datetime(day)),
            }
            if r.random() < 0.7:
                cond["onsetDateTime"] = (
                    day - datetime.timedelta(days=r.randint(0, 30))
                ).isoformat()
            conditions.append(cond)
        ctx["aml_condition_ids"] = [c["id"] for c in conditions] if ctx["aml"] else []
        return conditions

    def encounters(self, ctx: dict) -> list[dict]:
        r = self.rng
        encounters = []
        for i in range(r.randint(3, 25) if ctx["aml"] else r.randint(1, 4)):
            start_day = self.day_after(
                ctx["diagnosis_day"], (ctx["end"] - ctx["diagnosis_day"]).days
            )
            start = self.local_datetime(start_day)
            inpatient = r.random() < 0.5
            end = start + datetime.timedelta(
                days=r.randint(1, 40) if inpatient else 0, hours=r.randint(1, 6)
            )
            enc = {
                "resourceType": "Encounter",
                "id": f"{ctx['pid']}-enc-{i}",
                "identifier": [
                    {
                        "system": "https://dummy.example.org/fhir/sid/fall",
                        "value": f"{ctx['pid']}-{i}",
                    }
                ],
                "status": "finished" if r.random() < 0.9 else "in-progress",
                "class": coding(
                    ACT_CODE,
                    "IMP" if inpatient else "AMB",
                    "inpatient encounter" if inpatient else "ambulatory",
                ),
                "subject": ref("Patient", ctx["pid"]),
                "period": {"start": self.fhir_datetime(start)},
            }
            if enc["status"] == "finished":
                enc["period"]["end"] = self.fhir_datetime(end)
            encounters.append(enc)
        return encounters

    def other_conditions(self, ctx: dict) -> list[dict]:
        r = self.rng
        conditions = []
        for i in range(r.randint(2, 12) if ctx["aml"] else r.randint(0, 3)):
            code, display = r.choice(OTHER_ICD_CODES)
            day = self.day_after(ctx["diagnosis_day"], (ctx["end"] - ctx["diagnosis_day"]).days)
            cond = {
                "resourceType": "Condition",
                "id": f"{ctx['pid']}-cond-{i}",
                "code": {"coding": [coding(ICD10, code, display, version="2024")]},
                "subject": ref("Patient", ctx["pid"]),
                "recordedDate": self.fhir_datetime(self.local_datetime(day)),
                "verificationStatus": {
                    "coding": [
                        coding(
                            "http://terminology.hl7.org/CodeSystem/condition-ver-status",
                            "confirmed",
                        )
                    ]
                },
            }
            if ctx["encounter_ids"]:
                cond["encounter"] = ref("Encounter", r.choice(ctx["encounter_ids"]))
            if r.random() < 0.3:
                cond["onsetDateTime"] = day.isoformat()
            conditions.append(cond)
        return conditions

    def labs(self, ctx: dict, n: int | None = None) -> list[dict]:
        r = self.rng
        if n is None:
            n = max(1, int(r.gauss(self.labs_per_patient, self.labs_per_patient / 4)))
        span = max(1, (ctx["end"] - ctx["diagnosis_day"]).days)
        observations = []
        for i in range(n):
            day = ctx["diagnosis_day"] + datetime.timedelta(days=r.randint(-14, span))
            when = self.local_datetime(day)
            obs = {
                "resourceType": "Observation",
                "id": f"{ctx['pid']}-lab-{i}",
                "status": "final",
                "category": [{"coding": [coding(OBS_CATEGORY, "laboratory")]}],
                "subject": ref("Patient", ctx["pid"]),
            }
            if r.random() < 0.07:
                loinc, display, local = r.choice(CODED_LABS)
                result = r.random()
                if result < 0.6:
                    code, disp = r.choice(SNOMED_RESULTS)
                    lcode, ldisp = ("POS", "positiv") if code == "10828004" else ("NEG", "negativ")
                    value_codings = [
                        coding(
                            "https://dummy.example.org/fhir/CodeSystem/lab-result", lcode, ldisp
                        ),
                        coding(SNOMED, code, disp),
                    ]
                else:
                    lcode, ldisp = r.choice(LOCAL_RESULTS)
                    value_codings = [
                        coding("https://dummy.example.org/fhir/CodeSystem/lab-result", lcode, ldisp)
                    ]
                obs["valueCodeableConcept"] = {
                    "coding": value_codings,
                    "text": value_codings[0]["display"],
                }
            else:
                loinc, display, local, unit, mean, sd, decimals = r.choice(LABS)
                value = max(0.0, r.gauss(mean, sd))
                value = round(value, decimals) if decimals else int(round(value))
                obs["valueQuantity"] = {"value": value, "unit": unit, "system": UCUM, "code": unit}
            # ~10% of the observations only have a local code (exercises the fallback system)
            codings = [coding(LAB_FALLBACK_CODE_SYSTEM, local, display)]
            if r.random() > 0.1:
                codings.insert(0, coding(LOINC, loinc, display))
            obs["code"] = {"coding": codings, "text": display.split(" [")[0]}

            kind = r.random()
            if kind < 0.85:
                obs["effectiveDateTime"] = self.fhir_datetime(when)
            elif kind < 0.92:
                obs["effectivePeriod"] = {"start": self.fhir_datetime(when)}
            obs["issued"] = (
                (when + datetime.timedelta(hours=r.randint(1, 30)))
                .astimezone(datetime.UTC)
                .isoformat(timespec="milliseconds")
                .replace("+00:00", "Z")
            )
            observations.append(obs)
        return observations

    def procedures(self, ctx: dict) -> list[dict]:
        r = self.rng
        span = max(1, (ctx["end"] - ctx["diagnosis_day"]).days)
        procedures = []
        for i in range(r.randint(1, 15)):
            when = self.local_datetime(self.day_after(ctx["diagnosis_day"], span))
            proc = {
                "resourceType": "Procedure",
                "id": f"{ctx['pid']}-proc-{i}",
                "status": r.choice(["completed", "completed", "completed", "in-progress"]),
                "code": {
                    "coding": [
                        coding(
                            OPS, r.choice(PROCEDURE_OPS_CODES), version=r.choice(["2024", "2025"])
                        )
                    ]
                },
                "subject": ref("Patient", ctx["pid"]),
            }
            if r.random() < 0.7:
                proc["performedDateTime"] = self.fhir_datetime(when)
            else:
                proc["performedPeriod"] = {
                    "start": self.fhir_datetime(when),
                    "end": self.fhir_datetime(when + datetime.timedelta(hours=r.randint(1, 72))),
                }
            procedures.append(proc)
        return procedures

    def dosage(self, route) -> dict:
        r = self.rng
        snomed_code, snomed_display, edqm_code, edqm_display = route
        return {
            "text": f"{r.choice([1, 2, 3])}x taeglich",
            "route": {
                "coding": [
                    coding(SNOMED, snomed_code, snomed_display),
                    coding(EDQM, edqm_code, edqm_display),
                ]
            },
            "doseAndRate": [
                {
                    "doseQuantity": {
                        "value": round(r.uniform(5, 500), 1),
                        "unit": "mg",
                        "system": UCUM,
                        "code": "mg",
                    }
                }
            ],
        }

    def medication_usage(self, ctx: dict) -> list[dict]:
        r = self.rng
        span = max(1, (ctx["end"] - ctx["diagnosis_day"]).days)
        resources = []
        for resource_type in [
            "MedicationRequest",
            "MedicationStatement",
            "MedicationAdministration",
        ]:
            for i in range(r.randint(0, 12)):
                med = r.choice(MEDICATIONS)
                start = self.local_datetime(self.day_after(ctx["diagnosis_day"], span))
                end = start + datetime.timedelta(days=r.randint(0, 7), hours=r.randint(0, 12))
                res = {
                    "resourceType": resource_type,
                    "id": f"{ctx['pid']}-{resource_type.lower()}-{i}",
                    "subject": ref("Patient", ctx["pid"]),
                    "medicationReference": ref("Medication", med[0]),
                }
                dosage = self.dosage(r.choice(ROUTES))
                if resource_type == "MedicationRequest":
                    res["status"] = r.choice(["active", "completed", "stopped"])
                    res["intent"] = "order"
                    res["authoredOn"] = self.fhir_datetime(start)
                    if r.random() < 0.5:
                        dosage["timing"] = {"event": [self.fhir_datetime(start)]}
                    res["dosageInstruction"] = [dosage]
                elif resource_type == "MedicationStatement":
                    res["status"] = r.choice(["active", "completed"])
                    if r.random() < 0.5:
                        res["effectiveDateTime"] = self.fhir_datetime(start)
                    else:
                        res["effectivePeriod"] = {
                            "start": self.fhir_datetime(start),
                            "end": self.fhir_datetime(end),
                        }
                    res["dosage"] = [dosage]
                else:
                    res["status"] = r.choice(["completed", "in-progress", "not-done"])
                    if r.random() < 0.5:
                        res["effectiveDateTime"] = self.fhir_datetime(start)
                    else:
                        res["effectivePeriod"] = {
                            "start": self.fhir_datetime(start),
                            "end": self.fhir_datetime(end),
                        }
                    # MedicationAdministration.dosage is a single element
                    dosage.pop("doseAndRate")
                    dosage["dose"] = {"value": round(r.uniform(5, 500), 1), "unit": "mg"}
                    res["dosage"] = dosage
                resources.append(res)
        return resources

    # -- oBDS ----------------------------------------------------------------------------

    def obds_death(self, ctx: dict) -> list[dict]:
        r = self.rng
        if ctx["deceased_day"] is None or r.random() < 0.3:
            return []
        deaths = []
        for i in range(1 if r.random() < 0.85 else 2):
            cause = r.choice(AML_ICD_CODES + ["J18.9", "A41.9"]) if ctx["aml"] else "C50.9"
            deaths.append(
                {
                    "resourceType": "Observation",
                    "id": f"{ctx['pid']}-death-{i}",
                    "meta": {"profile": [PR_TOD]},
                    "status": "final",
                    "code": {"coding": [coding(SNOMED, "184305005", "Cause of death")]},
                    "subject": ref("Patient", ctx["pid"]),
                    "effectiveDateTime": (
                        ctx["deceased_day"] - datetime.timedelta(days=i * r.randint(0, 3))
                    ).isoformat(),
                    "interpretation": [{"coding": [coding(CS_TOD, r.choice(["J", "N", "U"]))]}],
                    "valueCodeableConcept": {"coding": [coding(ICD10, cause, version="2024")]},
                }
            )
        return deaths

    def obds(self, ctx: dict) -> list[dict]:
        r = self.rng
        pid = ctx["pid"]
        aml_condition = ctx["aml_condition_ids"][0]
        span = max(1, (ctx["end"] - ctx["diagnosis_day"]).days)

        def day() -> str:
            return self.day_after(ctx["diagnosis_day"], span).isoformat()

        resources = self.obds_death(ctx)

        for i in range(r.randint(1, 4)):
            code = "L"
            effective = day()
            if ctx["deceased_day"] is not None and i == 0 and r.random() < 0.7:
                code, effective = "T", ctx["deceased_day"].isoformat()
            resources.append(
                {
                    "resourceType": "Observation",
                    "id": f"{pid}-vitalstatus-{i}",
                    "meta": {"profile": [PR_VITALSTATUS]},
                    "status": "final",
                    "code": {"coding": [coding(LOINC, "67162-8", "Vital status")]},
                    "subject": ref("Patient", pid),
                    "effectiveDateTime": effective,
                    "valueCodeableConcept": {"coding": [coding(CS_VITALSTATUS, code)]},
                }
            )

        for i in range(r.randint(1, 3)):
            resources.append(
                {
                    "resourceType": "Observation",
                    "id": f"{pid}-ecog-{i}",
                    "meta": {"profile": [PR_ECOG]},
                    "status": "final",
                    "code": {"coding": [coding(SNOMED, "423740007", "ECOG performance status")]},
                    "subject": ref("Patient", pid),
                    "focus": [ref("Condition", aml_condition)],
                    "effectiveDateTime": day(),
                    "valueCodeableConcept": {"coding": [coding(CS_ECOG, str(r.randint(0, 4)))]},
                }
            )

        for i in range(r.randint(1, 4)):
            resources.append(
                {
                    "resourceType": "Observation",
                    "id": f"{pid}-verlauf-{i}",
                    "meta": {"profile": [PR_VERLAUF]},
                    "status": "final",
                    "code": {
                        "coding": [coding(SNOMED, "396432002", "Status of regression of tumor")]
                    },
                    "subject": ref("Patient", pid),
                    "focus": [ref("Condition", r.choice(ctx["aml_condition_ids"]))],
                    "effectiveDateTime": day(),
                    "valueCodeableConcept": {
                        "coding": [
                            coding(CS_VERLAUF, r.choice(["V", "T", "K", "P", "D", "B", "R"]))
                        ]
                    },
                }
            )

        for i, (text, values) in enumerate(
            [
                ("ELN 2022", ["guenstig", "intermediaer", "unguenstig"]),
                ("FAB-Klassifikation", ["M0", "M1", "M2", "M4", "M5"]),
            ]
        ):
            if r.random() < 0.6:
                value = r.choice(values)
                resources.append(
                    {
                        "resourceType": "Observation",
                        "id": f"{pid}-weitere-klass-{i}",
                        "meta": {"profile": [PR_WEITERE_KLASS]},
                        "status": "final",
                        "code": {"text": text},
                        "subject": ref("Patient", pid),
                        "focus": [ref("Condition", aml_condition)],
                        "effectiveDateTime": day(),
                        "valueCodeableConcept": {
                            "coding": [
                                coding("urn:dummy:" + text.lower().replace(" ", "-"), value)
                            ],
                            "text": value,
                        },
                    }
                )

        for i in range(r.randint(0, 4)):
            resources.append(
                {
                    "resourceType": "Observation",
                    "id": f"{pid}-genvar-{i}",
                    "meta": {"profile": [PR_GEN_VAR]},
                    "status": "final",
                    "code": {"coding": [coding(LOINC, "69548-6", "Genetic variant assessment")]},
                    "subject": ref("Patient", pid),
                    "focus": [ref("Condition", aml_condition)],
                    "effectiveDateTime": day(),
                    "interpretation": [{"coding": [coding(CS_GEN_VAR, r.choice(["P", "N", "U"]))]}],
                    "note": [{"text": r.choice(["FLT3-ITD", "NPM1", "CEBPA", "TP53", "RUNX1"])}],
                }
            )

        for i in range(r.randint(1, 5)):
            name, atc = r.choice(
                [
                    ("Cytarabin", "L01BC01"),
                    ("Daunorubicin", "L01DB02"),
                    ("Azacitidin", "L01BC07"),
                    ("Venetoclax", "L01XX52"),
                    ("Studienmedikation", None),
                ]
            )
            medication = {"text": name}
            if atc:
                medication["coding"] = [coding(ATC, atc, name)]
            resources.append(
                {
                    "resourceType": "MedicationStatement",
                    "id": f"{pid}-syst-med-{i}",
                    "meta": {"profile": [PR_SYST_MED]},
                    "status": "completed",
                    "subject": ref("Patient", pid),
                    "reasonReference": [ref("Condition", r.choice(ctx["aml_condition_ids"]))],
                    "effectivePeriod": {"start": day()},
                    "medicationCodeableConcept": medication,
                }
            )

        for i in range(r.randint(0, 3)):
            start = self.day_after(ctx["diagnosis_day"], span)
            radiotherapy = r.random() < 0.3
            proc = {
                "resourceType": "Procedure",
                "id": f"{pid}-obds-proc-{i}",
                "meta": {"profile": [PR_ST if radiotherapy else PR_SYST]},
                "status": "completed",
                "code": {
                    "coding": [
                        coding(
                            OPS,
                            "8-52" if radiotherapy else "8-54",
                            "Strahlentherapie" if radiotherapy else "Zytostatische Chemotherapie",
                            version="2025",
                        )
                    ]
                },
                "subject": ref("Patient", pid),
                "reasonReference": [ref("Condition", aml_condition)],
                "performedPeriod": {"start": start.isoformat()},
            }
            if r.random() < 0.8:
                end = start + datetime.timedelta(days=r.randint(1, 60))
                proc["performedPeriod"]["end"] = end.isoformat()
            if radiotherapy:
                proc["bodySite"] = [
                    {"coding": [coding(CS_BODYSITE, r.choice(["1.1", "2.4", "5.3"]))]}
                ]
            else:
                proc["usedCode"] = [{"text": r.choice(PROTOCOLS)}]
            resources.append(proc)
        return resources

    # -- shared resources ------------------------------------------------------------------

    def medications(self) -> list[dict]:
        resources = []
        for med_id, atc, name, pzn, form_code, form_display in MEDICATIONS:
            codings = []
            if atc:
                codings.append(coding(ATC, atc, name))
            if pzn:
                codings.append(coding(PZN, pzn, f"{name} 100 mg"))
            med = {"resourceType": "Medication", "id": med_id, "code": {"text": name}}
            if codings:
                med["code"]["coding"] = codings
            if form_code:
                med["form"] = {"coding": [coding(EDQM, form_code, form_display)]}
            med["ingredient"] = [
                {
                    "itemCodeableConcept": {"text": name},
                    "isActive": True,
                    "strength": {
                        "numerator": {"value": 100, "unit": "mg"},
                        "denominator": {"value": 1, "unit": "ml"},
                    },
                }
            ]
            resources.append(med)
        return resources

    # -- CSV side inputs ---------------------------------------------------------------------

    def csv_inputs(self, out: Path, patients: list[dict]) -> None:
        r = self.rng
        aml = [p for p in patients if p["aml"] and p["mrn"]]

        with open(out / "zenzy.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f, delimiter=";")
            w.writerow(
                [
                    "KIS-Patienten-ID",
                    "Datum",
                    "Zeit",
                    "Wirkstoff",
                    "Dosis",
                    "Therapieprotokoll",
                    "Applikationsart",
                    "Retoure",
                    "Herstellungs-ID",
                    "Herstellungsdatum",
                    "Herstellungszeit",
                ]
            )
            for p in r.sample(aml, k=int(len(aml) * 0.6)):
                for _ in range(r.randint(1, 30)):
                    when = self.local_datetime(self.day_after(p["diagnosis_day"], 200))
                    w.writerow(
                        [
                            p["mrn"],
                            when.strftime("%d.%m.%Y"),
                            when.strftime("%H:%M"),
                            r.choice(["Cytarabin", "Daunorubicin", "Idarubicin", "Azacitidin"]),
                            f"{r.randint(20, 3000)} mg",
                            r.choice(PROTOCOLS),
                            r.choice(["i.v.", "s.c.", "p.o."]),
                            r.choice(["FALSCH", "FALSCH", "FALSCH", "WAHR"]),
                            r.randint(10_000_000, 99_999_999),
                            when.strftime("%d.%m.%Y"),
                            when.strftime("%H:%M"),
                        ]
                    )
            # patients that are not part of the AML cohort
            for i in range(20):
                w.writerow(
                    [
                        str(9_000_000 + i),
                        "01.03.2024",
                        "10:00",
                        "Cytarabin",
                        "100 mg",
                        "7+3",
                        "i.v.",
                        "FALSCH",
                        1000 + i,
                        "01.03.2024",
                        "08:00",
                    ]
                )

        with open(out / "sap_medication.csv", "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f, delimiter=";")
            w.writerow(
                [
                    "FALL_ID",
                    "TEILFALL_ID",
                    "patient_mrn",
                    "REZEPT_ID",
                    "REZEPT_DATUM",
                    "AUFNAHME_DATUM",
                    "MEDIKAMENT",
                    "MENGE",
                ]
            )
            for p in r.sample(aml, k=int(len(aml) * 0.5)):
                for _ in range(r.randint(1, 10)):
                    day = self.day_after(p["diagnosis_day"], 300)
                    w.writerow(
                        [
                            r.randint(1, 10**8),
                            r.randint(1, 9),
                            p["mrn"],
                            r.randint(1, 10**9),
                            day.strftime("%d.%m.%Y"),
                            (day - datetime.timedelta(days=2)).isoformat(),
                            r.choice(["Allopurinol 300mg", "Posaconazol 100mg", "Aciclovir 400mg"]),
                            r.randint(1, 100),
                        ]
                    )

        files = {
            "genes.csv": (
                ["gene", "variant", "vaf"],
                lambda: [
                    r.choice(["FLT3", "NPM1", "CEBPA", "TP53", "RUNX1", "ASXL1"]),
                    r.choice(["ITD", "TKD", "c.860_863dup", "p.R882H"]),
                    round(r.uniform(0.01, 0.6), 3),
                ],
            ),
            "karyotypes.csv": (
                ["karyotype"],
                lambda: [
                    r.choice(
                        ["46,XY[20]", "46,XX[20]", "47,XY,+8[15]/46,XY[5]", "45,XX,-7[12]/46,XX[8]"]
                    )
                ],
            ),
            "eln_risk.csv": (
                ["eln_risk"],
                lambda: [r.choice(["favorable", "intermediate", "adverse"])],
            ),
        }
        for name, (columns, values) in files.items():
            with open(out / name, "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f, delimiter=",")
                w.writerow(["account_id", "patient_mrn", "document_date", "date", *columns])
                for p in r.sample(aml, k=int(len(aml) * 0.7)):
                    for _ in range(r.randint(1, 3)):
                        day = self.day_after(p["diagnosis_day"], 60)
                        w.writerow(
                            [
                                r.randint(1, 10**6),
                                p["mrn"],
                                day.isoformat(),
                                self.fhir_datetime(self.local_datetime(day)),
                                *values(),
                            ]
                        )


def transaction(resources: list[dict]) -> dict:
    return {
        "resourceType": "Bundle",
        "type": "transaction",
        "entry": [
            {
                "fullUrl": f"{r['resourceType']}/{r['id']}",
                "resource": r,
                "request": {"method": "PUT", "url": f"{r['resourceType']}/{r['id']}"},
            }
            for r in resources
        ],
    }


def generate(out: Path, n_patients: int, n_other: int, labs_per_patient: int, seed: int) -> None:
    bundle_dir = out / "bundles"
    bundle_dir.mkdir(parents=True, exist_ok=True)
    for old in bundle_dir.glob("*.json"):
        old.unlink()

    gen = Generator(seed, labs_per_patient, start=datetime.date(2018, 1, 1))
    with open(bundle_dir / "00000-medications.json", "w", encoding="utf-8") as f:
        json.dump(transaction(gen.medications()), f)

    contexts = []
    counts: dict[str, int] = {}
    specs = [(i, True) for i in range(n_patients)] + [(i, False) for i in range(n_other)]
    for i, aml in specs:
        resources, ctx = gen.patient(i, aml)
        contexts.append(ctx)
        for res in resources:
            counts[res["resourceType"]] = counts.get(res["resourceType"], 0) + 1
        name = f"{'aml' if aml else 'other'}-{i:05d}.json"
        with open(bundle_dir / name, "w", encoding="utf-8") as f:
            json.dump(transaction(resources), f)

    gen.csv_inputs(out, contexts)
    print(f"Wrote {len(specs) + 1} bundles to {bundle_dir}:")
    for resource_type, count in sorted(counts.items()):
        print(f"  {resource_type:26} {count:>9,}")


def upload(out: Path, fhir_url: str, workers: int) -> None:
    import requests

    session = requests.Session()
    files = sorted((out / "bundles").glob("*.json"))

    def post(path: Path) -> None:
        response = session.post(
            fhir_url,
            data=path.read_bytes(),
            headers={"Content-Type": "application/fhir+json", "Prefer": "return=minimal"},
            timeout=600,
        )
        if response.status_code >= 300:
            raise RuntimeError(f"{path.name}: {response.status_code} {response.text[:500]}")

    # medications first, since the other bundles reference them
    post(files[0])
    with ThreadPoolExecutor(max_workers=workers) as pool:
        for n, _ in enumerate(pool.map(post, files[1:]), start=2):
            if n % 200 == 0:
                print(f"  uploaded {n}/{len(files)} bundles", flush=True)
    print(f"Uploaded {len(files)} bundles to {fhir_url}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--out", type=Path, required=True, help="output directory")
    parser.add_argument("--patients", type=int, default=200, help="number of AML patients")
    parser.add_argument("--other-patients", type=int, default=None, help="non-AML patients")
    parser.add_argument("--labs-per-patient", type=int, default=100, help="mean lab values")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--upload", metavar="FHIR_URL", help="upload the bundles to this server")
    parser.add_argument("--skip-generate", action="store_true", help="only upload")
    parser.add_argument("--workers", type=int, default=4, help="parallel uploads")
    args = parser.parse_args()

    if not args.skip_generate:
        other = args.other_patients if args.other_patients is not None else args.patients // 10
        generate(args.out, args.patients, other, args.labs_per_patient, args.seed)
    if args.upload:
        upload(args.out, args.upload.rstrip("/"), args.workers)
    return 0


if __name__ == "__main__":
    sys.exit(main())
