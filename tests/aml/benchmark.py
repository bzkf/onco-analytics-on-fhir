"""Benchmark implementations of aml.py against each other (e.g. FHIR server vs. Delta tables).

Runs the steps extract_patients (incl. encounters, conditions, labs, procedures),
join_with_drug_data, extract_meds and de_identify for every implementation and repetition,
each step in a fresh process (see run_extraction.py), and reports the median wall time and
peak memory per method. The oBDS step (Spark) is not part of the comparison: its output is
generated once beforehand and copied into every run's results directory.

An implementation is NAME=PATH to its aml.py, with the suffix ":delta" if it reads the Delta
tables in DATA/delta instead of querying the FHIR server.

Usage:
    # once: oBDS (Pathling/Spark) output, needs Java 17 or 21
    python tests/aml/run_extraction.py --data DATA --results OBDS_DIR --step obds --delta
    # baseline: the version that queries the FHIR server
    git show v2.47.0:analytics_on_fhir/aml.py > /tmp/aml_fhir_server.py
    python tests/aml/benchmark.py --data DATA --obds-results OBDS_DIR --work WORK_DIR \
        --impl fhir-server=/tmp/aml_fhir_server.py --impl delta=analytics_on_fhir/aml.py:delta
"""

import argparse
import json
import shutil
import statistics
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
STEPS = ["patients", "drugs", "meds", "deidentify"]
METHODS = [
    "extract_encounters",
    "extract_conditions",
    "extract_labs",
    "extract_procedures",
    "extract_patients",
    "join_with_drug_data",
    "extract_meds",
    "de_identify",
]


def run(impl_name: str, module: Path, delta: bool, rep: int, args) -> dict:
    results = args.work / f"{impl_name}-{rep}"
    if results.exists():
        shutil.rmtree(results)
    (results / "aml").mkdir(parents=True)
    for csv in (args.obds_results / "aml").glob("df_obds_*.csv"):
        shutil.copy2(csv, results / "aml" / csv.name)

    methods: dict[str, dict] = {}
    step_seconds = {}
    spark_seconds = {}
    for step in STEPS:
        metrics_file = results / f"metrics-{step}.json"
        log_file = results / f"{step}.log"
        command = [
            sys.executable,
            str(HERE / "run_extraction.py"),
            "--data",
            str(args.data),
            "--results",
            str(results),
            "--step",
            step,
            "--aml-module",
            str(module),
            "--fhir-url",
            args.fhir_url,
            "--num-processes",
            str(args.num_processes),
            "--driver-memory",
            args.driver_memory,
            "--metrics-out",
            str(metrics_file),
        ]
        if delta:
            command.append("--delta")
        t0 = time.perf_counter()
        with open(log_file, "w") as log:
            subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=True)
        step_seconds[step] = time.perf_counter() - t0
        metrics = json.loads(metrics_file.read_text())
        for m in metrics["methods"]:
            methods[m["method"]] = m
        spark_seconds[step] = metrics["spark_startup_seconds"]
        print(
            f"  {impl_name} #{rep} {step:11} {step_seconds[step]:7.1f} s (process incl. imports"
            + f" and {spark_seconds[step]:.1f} s Spark startup)",
            flush=True,
        )
    return {"methods": methods, "step_seconds": step_seconds, "spark_seconds": spark_seconds}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--data", type=Path, required=True)
    parser.add_argument("--obds-results", type=Path, required=True)
    parser.add_argument("--work", type=Path, required=True)
    parser.add_argument("--impl", action="append", required=True, metavar="NAME=PATH[:delta]")
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--fhir-url", default="http://localhost:8090/fhir")
    parser.add_argument("--num-processes", type=int, default=1)
    parser.add_argument("--driver-memory", default="4g")
    args = parser.parse_args()
    args.data, args.obds_results, args.work = (
        args.data.resolve(),
        args.obds_results.resolve(),
        args.work.resolve(),
    )

    impls: dict[str, tuple[Path, bool]] = {}
    for item in args.impl:
        name, module = item.split("=", 1)
        delta = module.endswith(":delta")
        impls[name] = (Path(module.removesuffix(":delta")).resolve(), delta)

    runs: dict[str, list[dict]] = {name: [] for name in impls}
    # alternate the implementations, so a slow phase of the machine/server hits both
    for rep in range(args.repeat):
        for name, (module, delta) in impls.items():
            runs[name].append(run(name, module, delta, rep, args))

    (args.work / "benchmark.json").write_text(json.dumps(runs, indent=2))

    names = list(impls)
    print(
        f"\nMedian of {args.repeat} runs: time in s, peak memory in MiB of the Python process "
        + "(RSS and its anonymous part) and of the Spark JVM\n"
    )
    columns = ["time", "RSS", "anon", "JVM"]
    print("| method | " + " | ".join(f"{n} {c}" for n in names for c in columns) + " |")
    print("|---" * (1 + len(columns) * len(names)) + "|")
    for method in METHODS:
        cells = [method]
        for name in names:
            values = [r["methods"][method] for r in runs[name] if method in r["methods"]]
            if not values:
                cells += ["-"] * len(columns)
                continue
            cells += [
                f"{statistics.median(v['seconds'] for v in values):.2f}",
                f"{statistics.median(v['rss_peak_mib'] for v in values):.0f}",
                f"{statistics.median(v['anon_peak_mib'] for v in values):.0f}",
                f"{statistics.median(v['jvm_peak_mib'] for v in values):.0f}",
            ]
        print("| " + " | ".join(cells) + " |")
    for name in names:
        spark = {
            step: statistics.median(r["spark_seconds"][step] for r in runs[name]) for step in STEPS
        }
        total = {
            step: statistics.median(r["step_seconds"][step] for r in runs[name]) for step in STEPS
        }
        print(
            f"\n{name}: whole process per step (s): "
            + ", ".join(f"{s} {total[s]:.1f} (Spark startup {spark[s]:.1f})" for s in STEPS)
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
