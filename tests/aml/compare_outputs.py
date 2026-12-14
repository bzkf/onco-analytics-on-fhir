"""Compare the CSV outputs of two runs of the AML extraction (e.g. two implementations).

Every CSV file below the two results directories is compared cell by cell, as text. Files that
differ are reported per column with the number of differing rows and some examples. Values that
only differ in their number formatting ("36" vs "36.0") are reported separately as "numeric
format" differences, since they mean the same.

Usage:
    python tests/aml/compare_outputs.py RESULTS_A RESULTS_B
"""

import argparse
import sys
from pathlib import Path

import polars as pl


def read(path: Path) -> pl.DataFrame:
    separator = ";" if path.name.startswith("df_obds_") and "dictionary" not in path.name else ","
    return pl.read_csv(
        path, separator=separator, infer_schema=False, missing_utf8_is_empty_string=False
    )


def compare_file(a: Path, b: Path, examples: int) -> list[str]:
    df_a, df_b = read(a), read(b)
    problems = []
    common = [c for c in df_a.columns if c in df_b.columns]
    if set(df_a.columns) != set(df_b.columns):
        only_a = [c for c in df_a.columns if c not in df_b.columns]
        only_b = [c for c in df_b.columns if c not in df_a.columns]
        problems.append(f"columns differ: only in A {only_a}, only in B {only_b}")
    elif df_a.columns != df_b.columns:
        problems.append(f"column order differs:\n      A: {df_a.columns}\n      B: {df_b.columns}")
    if df_a.height != df_b.height:
        problems.append(f"row count differs: {df_a.height} vs {df_b.height}")
        return problems

    # the row order depends on the implementation (FHIR search vs. Spark): compare sorted rows
    df_a = df_a.select(common).sort(common, nulls_last=True)
    df_b = df_b.select(common).sort(common, nulls_last=True)

    for column in common:
        both = pl.DataFrame({"a": df_a[column], "b": df_b[column]})
        diff = both.filter(pl.col("a").ne_missing(pl.col("b")))
        if diff.height == 0:
            continue
        as_number = both.select(
            pl.col("a").cast(pl.Float64, strict=False), pl.col("b").cast(pl.Float64, strict=False)
        )
        numeric_only = (
            as_number.filter(pl.col("a").ne_missing(pl.col("b"))).height == 0
            and as_number["a"].null_count() == both["a"].null_count()
        )
        kind = "numeric format" if numeric_only else "values"
        sample = "\n".join(
            f"        {row['a']!r:>45} | {row['b']!r}" for row in diff.head(examples).to_dicts()
        )
        problems.append(f"{column}: {diff.height}/{both.height} rows differ ({kind})\n{sample}")
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("a", type=Path)
    parser.add_argument("b", type=Path)
    parser.add_argument("--examples", type=int, default=3)
    args = parser.parse_args()

    files_a = {p.relative_to(args.a) for p in args.a.rglob("*.csv")}
    files_b = {p.relative_to(args.b) for p in args.b.rglob("*.csv")}
    for name in sorted(files_a ^ files_b):
        print(f"ONLY IN {'A' if name in files_a else 'B'}: {name}")

    identical = 0
    for name in sorted(files_a & files_b):
        if (args.a / name).read_bytes() == (args.b / name).read_bytes():
            identical += 1
            continue
        problems = compare_file(args.a / name, args.b / name, args.examples)
        if not problems:
            print(f"SAME CONTENT, different bytes (e.g. quoting): {name}")
            continue
        print(f"DIFFERENT: {name}")
        for problem in problems:
            print(f"    {problem}")
    print(f"{identical} of {len(files_a & files_b)} common files are byte-identical")
    return 0


if __name__ == "__main__":
    sys.exit(main())
