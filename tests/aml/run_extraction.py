"""Run steps of the AML extraction (aml.py) against generated dummy data and measure them.

Every AMLStudy method that is called (including the nested extract_encounters/-conditions/...)
is wrapped to record its wall time and its peak memory, sampled in background threads:

- ``rss``: resident set size of this Python process. Includes memory allocated outside of
  Python objects (numpy, Arrow), which tracemalloc would miss, but also memory-mapped files.
- ``anon``: the anonymous part of that RSS (heap, no file mappings), i.e. what the process
  really allocated.
- ``jvm``: RSS of the child processes, i.e. the Spark driver JVM, if Spark is running.

Run each step in its own process to get comparable memory numbers: the RSS of a process
hardly ever shrinks, so the peak of a later step would otherwise include earlier steps.

Usage:
    # convert the generated bundles into Delta tables (one per resource type) in DATA/delta
    python tests/aml/run_extraction.py --data DATA --results DIR --step delta
    # run a step: with --delta, aml.py reads the Delta tables (DELTA_DATABASE_PATH); without it
    # the oBDS step reads the bundles and the other steps use the FHIR server (--fhir-url)
    python tests/aml/run_extraction.py --data DATA --results DIR --step patients --delta
"""

import argparse
import contextlib
import functools
import importlib.util
import json
import os
import sys
import threading
import time
from pathlib import Path

import psutil

REPO = Path(__file__).resolve().parents[2]
STEPS = ["obds", "patients", "drugs", "meds", "deidentify"]
STEP_METHODS = {
    "obds": "extract_from_obds",
    "patients": "extract_patients",
    "drugs": "join_with_drug_data",
    "meds": "extract_meds",
    "deidentify": "de_identify",
}
MEASURED_METHODS = [
    "extract_from_obds",
    "extract_patients",
    "extract_encounters",
    "extract_conditions",
    "extract_labs",
    "extract_procedures",
    "join_with_drug_data",
    "extract_meds",
    "de_identify",
]
RESOURCE_TYPES = [
    "Patient",
    "Condition",
    "Encounter",
    "Observation",
    "Procedure",
    "Medication",
    "MedicationRequest",
    "MedicationStatement",
    "MedicationAdministration",
    "AdverseEvent",
]
# the same packages as analytics_on_fhir/main.py
SPARK_PACKAGES = [
    "au.csiro.pathling:library-runtime:10.0.0",
    "io.delta:delta-spark_2.13:4.0.1",
]


def read_status() -> tuple[int, int]:
    """VmRSS and RssAnon of this process in bytes."""
    values = {}
    with open("/proc/self/status") as f:
        for line in f:
            key, _, rest = line.partition(":")
            if key in ("VmRSS", "RssAnon"):
                values[key] = int(rest.split()[0]) * 1024
    return values["VmRSS"], values["RssAnon"]


class MemorySampler:
    """Tracks the peak memory of this process and its children per running measurement."""

    KINDS = ("rss", "anon", "jvm")

    def __init__(self, interval: float = 0.002, child_interval: float = 0.05):
        self.process = psutil.Process()
        self.interval = interval
        self.child_interval = child_interval
        self.jvm = 0
        self.active: dict[str, dict[str, int]] = {}
        self.lock = threading.Lock()
        threading.Thread(target=self._run, daemon=True).start()
        threading.Thread(target=self._run_children, daemon=True).start()

    def children_rss(self) -> int:
        total = 0
        for child in self.process.children(recursive=True):
            with contextlib.suppress(psutil.NoSuchProcess):
                total += child.memory_info().rss
        return total

    def current(self) -> dict[str, int]:
        rss, anon = read_status()
        return {"rss": rss, "anon": anon, "jvm": self.jvm}

    def _update(self, values: dict[str, int]) -> None:
        with self.lock:
            for peaks in self.active.values():
                for kind, value in values.items():
                    if value > peaks[kind]:
                        peaks[kind] = value

    def _run(self) -> None:
        while True:
            rss, anon = read_status()
            self._update({"rss": rss, "anon": anon})
            time.sleep(self.interval)

    def _run_children(self) -> None:
        while True:
            self.jvm = self.children_rss()
            self._update({"jvm": self.jvm})
            time.sleep(self.child_interval)

    def start(self, name: str) -> dict[str, int]:
        values = self.current()
        with self.lock:
            self.active[name] = dict(values)
        return values

    def stop(self, name: str) -> dict[str, int]:
        values = self.current()
        with self.lock:
            peaks = self.active.pop(name)
        return {kind: max(peaks[kind], values[kind]) for kind in self.KINDS}


def mib(value: int) -> float:
    return round(value / 2**20, 1)


def instrument(study, sampler: MemorySampler, metrics: list[dict]) -> None:
    for name in MEASURED_METHODS:
        method = getattr(study, name, None)
        if method is None:
            continue

        @functools.wraps(method)
        def wrapper(*args, __name=name, __method=method, **kwargs):
            start = sampler.start(__name)
            t0 = time.perf_counter()
            try:
                return __method(*args, **kwargs)
            finally:
                seconds = time.perf_counter() - t0
                peak = sampler.stop(__name)
                entry = {"method": __name, "seconds": round(seconds, 3)}
                for kind in MemorySampler.KINDS:
                    entry[f"{kind}_start_mib"] = mib(start[kind])
                    entry[f"{kind}_peak_mib"] = mib(peak[kind])
                metrics.append(entry)

        setattr(study, name, wrapper)


def configure_environment(args) -> None:
    data = args.data.resolve()
    env = {
        "STUDY_NAME": "aml",
        "LOCATION": "DUMMY",
        "RESULTS_DIRECTORY_PATH": str(args.results.resolve()),
        "FHIR_BUNDLES_PATH": str(data / "bundles"),
        "DELTA_DATABASE_PATH": str(data / "delta") if args.delta else "",
        "FHIR_BASE_URL": args.fhir_url,
        "FHIR_PATIENT_IDENTIFIER_SYSTEM": "https://dummy.example.org/fhir/sid/patienten-id",
        "FHIR_NUM_PROCESSES": str(args.num_processes),
        "FHIR_CHUNK_SIZE": str(args.chunk_size),
        "AML_LAB_FALLBACK_CODE_SYSTEM": "https://dummy.example.org/fhir/CodeSystem/lab-local",
        "AML_USE_CYTOSTATICS_DATA": "true",
        "AML_CSV_INPUT_FILE": str(data / "zenzy.csv"),
        "AML_EXTRA_MEDICATION_FILE": str(data / "sap_medication.csv"),
        "AML_GENES_FILE": str(data / "genes.csv"),
        "AML_KARYOTYPES_FILE": str(data / "karyotypes.csv"),
        "AML_ELN_RISK_FILE": str(data / "eln_risk.csv"),
        # fixed key, so the de-identified outputs of different runs can be compared
        "AML_CRYPTO_HASH_KEY": "dummy-key-for-testing-only-0123456789abcdef",
    }
    os.environ.update(env)


def load_module(path: Path, name: str = "aml_under_test"):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def pathling_context(driver_memory: str):
    """A PathlingContext configured like the one in analytics_on_fhir/main.py."""
    from pathling.context import PathlingContext
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[*]")
        .appName("aml-dummy")
        .config("spark.jars.packages", ",".join(SPARK_PACKAGES))
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )
        .config("spark.driver.memory", driver_memory)
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return PathlingContext.create(
        spark, enable_extensions=True, enable_delta=True, enable_terminology=False
    )


def write_delta(args) -> None:
    pc = pathling_context(args.driver_memory)
    t0 = time.perf_counter()
    data_dir = args.data.resolve()
    data = pc.read.bundles(str(data_dir / "bundles"), resource_types=RESOURCE_TYPES)
    data.write.delta(str(data_dir / "delta"), save_mode="overwrite")
    print(f"Wrote Delta tables to {data_dir / 'delta'} in {time.perf_counter() - t0:.1f} s")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--data", type=Path, required=True, help="generate_dummy_data.py output")
    parser.add_argument("--results", type=Path, required=True, help="results directory")
    parser.add_argument("--step", choices=[*STEPS, "all", "delta"], default="all")
    parser.add_argument("--aml-module", type=Path, default=REPO / "analytics_on_fhir" / "aml.py")
    parser.add_argument(
        "--delta",
        action="store_true",
        help="read the Delta tables in DATA/delta (DELTA_DATABASE_PATH) instead of the bundles",
    )
    parser.add_argument("--fhir-url", default="http://localhost:8090/fhir")
    parser.add_argument("--num-processes", type=int, default=1)
    parser.add_argument("--chunk-size", type=int, default=100)
    parser.add_argument("--driver-memory", default="4g")
    parser.add_argument("--metrics-out", type=Path)
    args = parser.parse_args()

    if args.step == "delta":
        write_delta(args)
        sys.stdout.flush()
        os._exit(0)

    configure_environment(args)
    # settings.py also reads a .env file from the working directory: don't pick up a local one
    args.results.mkdir(parents=True, exist_ok=True)
    os.chdir(args.results.resolve())
    sys.path.insert(0, str(REPO / "analytics_on_fhir"))

    sampler = MemorySampler()
    t0 = time.perf_counter()
    from settings import settings

    aml = load_module(args.aml_module.resolve())
    # the module may be a copy elsewhere (e.g. from git show), read the code lists and
    # catalogues (icd_codes_aml.csv, ATC, OPS) from analytics_on_fhir/
    aml.HERE = REPO / "analytics_on_fhir"
    import_seconds = time.perf_counter() - t0

    steps = STEPS if args.step == "all" else [args.step]
    # start Spark only where the step needs it: the oBDS step always, the steps that used to
    # query the FHIR server only when they read the Delta tables
    needs_spark = "obds" in steps or (args.delta and bool({"patients", "meds"} & set(steps)))
    data = None
    spark_seconds = 0.0
    if needs_spark:
        t0 = time.perf_counter()
        pc = pathling_context(args.driver_memory)
        if args.delta:
            data = pc.read.delta(settings.delta_database_path)
        else:
            data = pc.read.bundles(settings.fhir_bundles_path, resource_types=RESOURCE_TYPES)
        spark_seconds = time.perf_counter() - t0

    metrics: list[dict] = []
    study = aml.AMLStudy(settings, data)
    instrument(study, sampler, metrics)
    for step in steps:
        getattr(study, STEP_METHODS[step])()

    result = {
        "module": str(args.aml_module),
        "steps": steps,
        "delta": args.delta,
        "import_seconds": round(import_seconds, 3),
        "spark_startup_seconds": round(spark_seconds, 3),
        "methods": metrics,
    }
    if args.metrics_out:
        args.metrics_out.write_text(json.dumps(result, indent=2))
    if needs_spark:
        print(f"{'spark startup':22} {spark_seconds:8.2f} s")
    for m in metrics:
        print(
            f"{m['method']:22} {m['seconds']:8.2f} s   peak RSS {m['rss_peak_mib']:7.1f} MiB"
            + f"   anon {m['anon_peak_mib']:7.1f} MiB   JVM {m['jvm_peak_mib']:7.1f} MiB",
            flush=True,
        )
    # Pathling/Spark may keep non-daemon threads alive
    sys.stdout.flush()
    os._exit(0)


if __name__ == "__main__":
    main()
