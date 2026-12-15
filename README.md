# UPI Big Data Analytics

A local learning project that validates fictional UPI transactions, stores them
in HDFS, transforms them with PySpark into typed Parquet, and calculates five
summaries using Spark SQL. This is batch processing with Spark `local[2]`, not a
distributed Spark cluster or a production fraud detection system.

```text
synthetic CSV -> HDFS -> PySpark validation and transformation -> HDFS Parquet -> Spark SQL
```

## Stack and files

- Hadoop HDFS 3.4.3 via Docker Compose; Python 3.11, Java 17, PySpark 3.5.5 in an isolated image.
- `spark/analytics.py`: validation, transformation, write and SQL summaries.
- `spark/Dockerfile`: Spark image; `scripts/run_spark.ps1`: build and run.
- `scripts/generate_sample_data.py`: deterministic fictional input generator.
- `tests/test_pipeline.py`: local automated tests.
- `hadoop/config/`: HDFS configuration; `data/raw/` and `data/processed/`: ignored local data directories.
- `hive/sql/`: incomplete legacy Hive/Tez experiment, not required for Spark.

## Prerequisites

Docker Desktop with Compose v2, PowerShell, Python 3.11 (for generation), network
access for building the image, and sufficient Docker memory (about 4 GiB or
more). The Dockerfile assumes an AMD64 Java installation path.

## Fresh clone: HDFS only

The Compose file interpolates `HIVE_DB_PASSWORD` even when starting only HDFS.
Set an arbitrary non-secret placeholder for Compose parsing; no database is
started by the commands below. Use this value only for this HDFS-only example.

```powershell
$env:HIVE_DB_PASSWORD = 'unused-hdfs-only-placeholder'
docker compose config --quiet
docker compose up -d namenode datanode
docker compose ps
```

Wait for both HDFS services to become healthy. These commands do not require
PostgreSQL, Hive Metastore or HiveServer2. This fresh-clone procedure has not
yet been independently tested on a clean Docker installation.

Generate a fictional file; the generator refuses to overwrite an existing file:

```powershell
python .\scripts\generate_sample_data.py
$namenode = docker compose ps -q namenode
docker cp .\data\raw\upi_transactions_synthetic.csv "${namenode}:/tmp/upi_transactions_synthetic.csv"
docker compose exec namenode hdfs dfs -mkdir -p /upi/raw
docker compose exec namenode hdfs dfs -put /tmp/upi_transactions_synthetic.csv /upi/raw/upi_transactions_synthetic.csv
```

The sample is entirely fictional and deterministic. It is **not** the original
100-row dataset used for the historical results below. Choose `--count N` and
an unused `--output` to generate another size; use the same N with the runner.
Check that the HDFS destination does not exist before upload. The upload command
does not use `-f` and must not replace an existing file.

## Run Spark

```powershell
.\scripts\run_spark.ps1 `
  -InputPath 'hdfs://namenode:9000/upi/raw/upi_transactions_synthetic.csv' `
  -OutputPath 'hdfs://namenode:9000/upi/processed/upi_transactions_synthetic_v1' `
  -ExpectedCount 100
```

The runner builds the image and attaches a temporary container to the project
network. For a non-default Compose project, supply `-Network` explicitly. The
default input and output point to the original sample and v2 output respectively.
Use a fresh output path for every run: the job refuses existing destinations.
It never deletes an existing output. After a failed write, inspect any partial
path and decide on a new destination rather than overwriting it. Never use
`docker compose down -v` when volumes contain data to preserve.

## Schema and validation

CSV columns in order: `transaction_id,timestamp,sender_id,receiver_id,amount,transaction_type,merchant_category,device_type,state,is_fraud`.
All fields are required; IDs must be unique; the count must equal the configured
count; timestamp format is `yyyy-MM-dd HH:mm:ss`; amount must be a non-negative
decimal fitting `decimal(12,2)` with at most two fractional digits; fraud must
be `0` or `1`. Output retains these ten columns, casting timestamp to
`timestamp` (UTC), amount to `decimal(12,2)` and fraud to `tinyint`, and adds
`risk_status` (`fraud` or `non_fraud`). The job reads Parquet back and checks
schema and row count before printing SQL summaries.

## Verified historical results

An earlier independent read-only audit of the original v1 dataset established
100 records, 100 unique IDs and exact field-by-field correspondence with its
source. Total amount was 1,223,071.94; average 12,230.7194; min 150.00; max
91,203.75. Fraud: 15 records / 938,021.69; non-fraud: 85 / 285,050.25.
P2M: 69 / 968,584.45; P2P: 31 / 254,487.49. These are **not** expected results
for the new synthetic dataset. The earlier v1 output has no `risk_status`.

On 15 December 2026 the original source was also written to v2. Independent
read-back verified 100 rows, 100 unique IDs, all ten original transformed fields
matching in both directions, 15 `fraud` and 85 `non_fraud` labels, and the same
five aggregate results. The writing run itself stopped after writing because
its original exact schema comparison treated Parquet's nullable metadata as a
type mismatch. That comparison was corrected and the complete corrected job
subsequently passed on a separate local synthetic dataset; v2 was not rewritten.

## Tests

After building the image, run the tests on local container storage only:

```powershell
docker run --rm --network none --hostname localhost -e SPARK_LOCAL_IP=127.0.0.1 --entrypoint python -v "${PWD}:/workspace:ro" -w /workspace upi-pyspark:3.5.5 -m unittest discover -s tests -v
```

On 15 December 2026, 8 tests passed using the final rebuilt PySpark 3.5.5 image
and source mounted read-only. A separate full local synthetic run with the
corrected image also completed and produced all five SQL summaries. PySpark
emitted socket resource warnings during tests, without failures.

## Troubleshooting and limitations

- If Compose complains about a missing password during HDFS-only startup, set the placeholder above in the same PowerShell process.
- If Windows PowerShell blocks local scripts under its execution policy, use a
  process-scoped invocation such as `powershell -NoProfile -ExecutionPolicy Bypass -File .\scripts\run_spark.ps1` followed by the same parameters shown above. This does not change the persistent execution policy.
- If the output already exists, specify an unused path; do not overwrite v1 or other existing data.
- If the NameNode cannot be found, check `docker compose ps` and pass the Docker network using `-Network`.
- `HADOOP_USER_NAME=hadoop` is only a convenience for this unauthenticated local learning environment; it is not production identity or access control.
- Image tags and OS packages are not digest pinned. The job does not claim streaming, ML, production deployment, or large-scale benchmarks.

## Legacy Hive/Tez

Hive/Tez remains an incomplete experiment with execution-layer and staging
issues; Spark does not depend on it. For the legacy service only, obtain
`postgresql-42.7.5.jar` from the [official pgJDBC download site](https://jdbc.postgresql.org/download/)
and place it in `hive/ext-jars/`. That driver uses the [BSD-2-Clause license](https://jdbc.postgresql.org/license/);
review notices if redistributing.

## License

Original project code is licensed under the [MIT License](LICENSE), copyright
2026 Lakshmi Prabha V. Third-party dependencies retain their respective licenses;
the project license does not change those terms.

