"""How AMLStudy.extract_patients merges the death information of its four sources."""

from types import SimpleNamespace

import pandas as pd
import pytest

from analytics_on_fhir.aml import AMLStudy

VS_COLUMNS = ["observation_patient_reference", "status", "effective_dateTime", "vitalstatus_code"]


@pytest.fixture
def extract(tmp_path):
    def _extract(patients, fhir_vs=(), obds_deaths=(), obds_vs=()):
        """
        patients: {mrn: (deceasedBoolean, deceasedDateTime)}, obds_deaths: [(mrn, date)],
        fhir_vs and obds_vs: [(mrn, code, date)]. Returns the output rows by mrn.
        """
        study = object.__new__(AMLStudy)  # __init__ needs a FHIR server
        study.output_dir = str(tmp_path)
        study.settings = SimpleNamespace(
            fhir=SimpleNamespace(patient_identifier_system="mrn", page_count=1, limit_patients=None)
        )
        # like fhir-pyrate, leave out columns that no resource has a value for
        patient_df = pd.DataFrame(
            [
                {
                    "patient_id": mrn,
                    "patient_mrn": mrn,
                    "deceased_boolean": boolean,
                    "deceased_dateTime": date,
                }
                for mrn, (boolean, date) in patients.items()
            ]
        ).dropna(axis=1, how="all")
        condition_df = pd.DataFrame(
            [
                {"condition_id": f"c-{mrn}", "condition_patient_reference": f"Patient/{mrn}"}
                for mrn in patients
            ]
        )
        study.search = SimpleNamespace(
            steal_bundles_to_dataframe=lambda **_: {
                "Patient": patient_df,
                "Condition": condition_df,
            }
        )
        study.extract_fhir_vitalstatus = lambda _: pd.DataFrame(
            [(f"Patient/{mrn}", "final", date, code) for mrn, code, date in fhir_vs],
            columns=VS_COLUMNS,
        )
        for name in ("encounters", "conditions", "labs", "procedures"):
            setattr(study, f"extract_{name}", lambda patient_list: None)

        pd.DataFrame(
            [(mrn, date, "U", "C92.0") for mrn, date in obds_deaths],
            columns=["patient_mrn", "death_dateTime", "death_caused_by_tumor", "cause_of_death"],
        ).to_csv(tmp_path / "df_obds_deaths.csv", sep=";", index=False)
        pd.DataFrame(
            obds_vs, columns=["patient_mrn", "vitalstatus_code", "effective_dateTime"]
        ).to_csv(tmp_path / "df_obds_vitalstatus.csv", sep=";", index=False)

        study.extract_patients()

        result = pd.read_csv(tmp_path / "aml_all_patients.csv", dtype={"patient_mrn": str})
        assert len(result) == len(patients)
        assert not [c for c in result.columns if "vs_death" in c or c == "death_dateTime"]
        return result.set_index("patient_mrn")

    return _extract


def death(result, mrn="a"):
    date = result.loc[mrn, "deceased_dateTime"]
    return bool(result.loc[mrn, "deceased"]), None if pd.isna(date) else str(date)[:10]


ALIVE = (None, None)


@pytest.mark.parametrize(
    ("patient", "fhir_vs", "expected"),
    [
        ((None, "2021-03-01"), [], "2021-03-01"),
        ((True, None), [], None),
        (ALIVE, [("a", "T", "2021-03-01")], "2021-03-01"),
        (ALIVE, [("a", "T", None)], None),
    ],
)
def test_obds_alive_status_never_resets_a_fhir_death(extract, patient, fhir_vs, expected):
    result = extract({"a": patient}, fhir_vs=fhir_vs, obds_vs=[("a", "L", "2022-01-01")])
    assert death(result) == (True, expected)


@pytest.mark.parametrize(
    ("fhir_date", "obds_date"), [("2021-03-01", "2021-03-05"), ("2021-03-05", "2021-03-01")]
)
def test_earliest_date_of_death_wins(extract, fhir_date, obds_date):
    result = extract({"a": (None, fhir_date)}, obds_deaths=[("a", obds_date)])
    assert death(result) == (True, "2021-03-01")


def test_earliest_of_multiple_obds_deaths_wins(extract):
    result = extract({"a": ALIVE}, obds_deaths=[("a", None), ("a", "2021-03-05"), ("a", "2021-03")])
    assert death(result) == (True, "2021-03-01")


@pytest.mark.parametrize("documented", ["2020-12-01", "2021-09-01"])
@pytest.mark.parametrize("source", ["fhir_vs", "obds_vs"])
@pytest.mark.parametrize("date_from_obds", [True, False])
def test_vitalstatus_date_does_not_replace_date_of_death(
    extract, documented, source, date_from_obds
):
    patient = ALIVE if date_from_obds else (None, "2021-03-01")
    deaths = [("a", "2021-03-01")] if date_from_obds else []
    result = extract({"a": patient}, obds_deaths=deaths, **{source: [("a", "T", documented)]})
    assert death(result) == (True, "2021-03-01")


def test_earliest_vitalstatus_date_is_the_fallback(extract):
    result = extract(
        {"a": ALIVE, "b": ALIVE},
        fhir_vs=[("a", "T", "2021-09-01"), ("b", "T", "2021-05-01T10:00:00+02:00")],
        obds_vs=[("a", "T", "2021-08-01"), ("a", "T", "2021-10-01"), ("b", "T", "2021-06-01")],
    )
    assert death(result, "a") == (True, "2021-08-01")
    assert death(result, "b") == (True, "2021-05-01")


def test_obds_deaths_without_a_date_are_kept(extract):
    result = extract(
        {"a": ALIVE, "b": ALIVE, "c": ALIVE},
        obds_deaths=[("a", None)],
        obds_vs=[("b", "T", None), ("c", "L", "2022-01-01")],
    )
    assert death(result, "a") == (True, None)
    assert result.loc["a", "cause_of_death"] == "C92.0"
    assert death(result, "b") == (True, None)
    assert death(result, "c") == (False, None)


@pytest.mark.parametrize("source", ["patients", "fhir_vs", "obds_deaths", "obds_vs"])
def test_mixed_date_formats(extract, source):
    dates = {"a": "2021-03-01", "b": "2021-04-01T10:00:00+02:00", "c": "2021-05"}
    if source == "patients":
        result = extract({mrn: (None, date) for mrn, date in dates.items()})
    else:
        rows = [
            (mrn, date) if source == "obds_deaths" else (mrn, "T", date)
            for mrn, date in dates.items()
        ]
        result = extract(dict.fromkeys(dates, ALIVE), **{source: rows})
    assert [death(result, mrn) for mrn in dates] == [
        (True, "2021-03-01"),
        (True, "2021-04-01"),
        (True, "2021-05-01"),
    ]


def test_no_deaths(extract):
    result = extract({"a": ALIVE}, obds_vs=[("a", "L", "2022-01-01"), ("a", "L", "9999-12-31")])
    assert death(result) == (False, None)
    assert result.loc["a", "last_follow_up_datetime"].startswith("2022-01-01")
