# Testing the AML extraction with dummy data

Scripts to run [aml.py](../../analytics_on_fhir/aml.py) end to end against synthetic data, to
compare the outputs of two versions of it, and to benchmark them. All data is randomly generated.

- [generate_dummy_data.py](generate_dummy_data.py): generates FHIR transaction bundles (AML and
  other patients, diagnoses, encounters, labs, procedures, medication, oBDS resources) and the CSV
  side inputs (Zenzy, SAP medication, genes, karyotypes, ELN risk), optionally uploads the bundles
  to a FHIR server
- [compose.yaml](compose.yaml): Blaze FHIR server on <http://localhost:8090/fhir>, only needed to
  run versions of aml.py that still query a FHIR server
- [run_extraction.py](run_extraction.py): converts the bundles to Delta tables, runs steps of the
  extraction and measures wall time and peak memory (Python process and Spark JVM) per method
- [compare_outputs.py](compare_outputs.py): compares the CSV outputs of two runs cell by cell,
  independent of row and column order
- [benchmark.py](benchmark.py): runs implementations several times and reports the median time
  and memory per method

Spark needs Java 17 or 21.

## Run the extraction

aml.py reads all FHIR resources with Pathling from the Delta tables in `DELTA_DATABASE_PATH`,
one table per resource type, as written by fhir-to-lakehouse or by Pathling's
`data.write.delta()`.

```sh
uv run tests/aml/generate_dummy_data.py --out /tmp/aml-data --patients 1500 --labs-per-patient 200
# write the bundles to Delta tables in /tmp/aml-data/delta
uv run tests/aml/run_extraction.py --data /tmp/aml-data --results /tmp/aml-results --step delta

for step in obds patients drugs meds deidentify; do
  uv run tests/aml/run_extraction.py --data /tmp/aml-data --results /tmp/aml-results --step $step --delta
done
```

The results are written to `/tmp/aml-results/aml/`. `run_extraction.py` sets all settings via
environment variables (see `configure_environment`), including a fixed `AML_CRYPTO_HASH_KEY`, so
the de-identified outputs of different runs can be compared.

## Compare with the version that queried a FHIR server

Up to v2.47.0, aml.py read encounters, conditions, labs, procedures and medication from a FHIR
server with fhir_pyrate. To compare against it, load the same data into Blaze:

```sh
docker compose -f tests/aml/compose.yaml -p aml-dummy up -d
uv run tests/aml/generate_dummy_data.py --out /tmp/aml-data --skip-generate \
  --upload http://localhost:8090/fhir

git show v2.47.0:analytics_on_fhir/aml.py > /tmp/aml_fhir_server.py
uv run tests/aml/run_extraction.py --data /tmp/aml-data --results /tmp/aml-obds --step obds --delta
uv run tests/aml/benchmark.py --data /tmp/aml-data --obds-results /tmp/aml-obds \
  --work /tmp/aml-benchmark --repeat 3 \
  --impl fhir-server=/tmp/aml_fhir_server.py --impl delta=analytics_on_fhir/aml.py:delta

uv run tests/aml/compare_outputs.py /tmp/aml-benchmark/fhir-server-0/aml /tmp/aml-benchmark/delta-0/aml
```

Every step runs in its own process, since a process rarely returns memory to the operating
system: the peak memory of a later step would otherwise include the earlier ones. Each step
that reads the Delta tables starts its own Spark session, which `run_extraction.py` reports as
"spark startup" (in main.py, all steps share one session).
