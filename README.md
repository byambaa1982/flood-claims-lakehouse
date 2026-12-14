# flood-claims-lakehouse

A small, end-to-end data lakehouse on AWS, built on public flood insurance
claims. It takes about one million claims from FEMA's National Flood Insurance
Program, lands them in S3, cleans them with a Glue Spark job, models them with
dbt on Athena, and runs the whole thing from one Airflow DAG. On top sits a
question assistant: ask in plain English, and Claude on Amazon Bedrock writes
the SQL, runs it on Athena and answers with the figures. A small FastAPI
service puts the marts and the assistant behind an API key.

It also runs with no AWS account and no network. One command writes a million
made-up claims, cleans them with DuckDB, builds the same dbt models, and checks
the result against the known answer to the cent:

```bash
pip install -r requirements.txt dbt-core dbt-duckdb
python -m offline.run --rows 1000000        # about 15 seconds
```

This is a personal project. I built it to show how I put a pipeline together
on AWS: infrastructure as code, tested transformations, data quality checks
that stop a bad load, and a cost limit on every piece.

| | On AWS | Offline |
|---|---|---|
| Data | 1,022,329 public FEMA claims | 1,000,000 made-up claims, same fields |
| Clean | Glue Spark job, 140 s | DuckDB, 2.4 s |
| Model and test | dbt on Athena, 21 s | dbt on DuckDB, 4.7 s |
| Proof it is right | Row count matches the source API | Claims and dollars match a known answer exactly |
| Cost of a run | About $0.03 | Nothing |

## Tech stack

<table>
  <tr>
    <td align="center" width="110"><img src="docs/icons/python.svg" height="44" alt="Python"><br><sub>Python</sub></td>
    <td align="center" width="110"><img src="docs/icons/spark.svg" height="44" alt="Apache Spark"><br><sub>Apache&nbsp;Spark</sub></td>
    <td align="center" width="110"><img src="docs/icons/s3.svg" height="44" alt="Amazon S3"><br><sub>Amazon&nbsp;S3</sub></td>
    <td align="center" width="110"><img src="docs/icons/glue.svg" height="44" alt="AWS Glue"><br><sub>AWS&nbsp;Glue</sub></td>
    <td align="center" width="110"><img src="docs/icons/athena.svg" height="44" alt="Amazon Athena"><br><sub>Amazon&nbsp;Athena</sub></td>
    <td align="center" width="110"><img src="docs/icons/dbt.svg" height="44" alt="dbt"><br><sub>dbt</sub></td>
    <td align="center" width="110"><img src="docs/icons/airflow.svg" height="44" alt="Apache Airflow"><br><sub>Apache&nbsp;Airflow</sub></td>
  </tr>
  <tr>
    <td align="center" width="110"><img src="docs/icons/fastapi.svg" height="44" alt="FastAPI"><br><sub>FastAPI</sub></td>
    <td align="center" width="110"><img src="docs/icons/bedrock.svg" height="44" alt="Amazon Bedrock"><br><sub>Amazon&nbsp;Bedrock</sub></td>
    <td align="center" width="110"><img src="docs/icons/claude.svg" height="44" alt="Claude"><br><sub>Claude</sub></td>
    <td align="center" width="110"><img src="docs/icons/terraform.svg" height="44" alt="Terraform"><br><sub>Terraform</sub></td>
    <td align="center" width="110"><img src="docs/icons/docker.svg" height="44" alt="Docker"><br><sub>Docker</sub></td>
    <td align="center" width="110"><img src="docs/icons/github-actions.svg" height="44" alt="GitHub Actions"><br><sub>GitHub&nbsp;Actions</sub></td>
    <td align="center" width="110"><img src="docs/icons/pytest.svg" height="44" alt="pytest"><br><sub>pytest</sub></td>
  </tr>
</table>

| Layer | Tools |
|---|---|
| Ingest | Python, the OpenFEMA API |
| Storage | Amazon S3: gzipped JSON Lines raw, Parquet curated |
| Processing | AWS Glue running Apache Spark (PySpark) |
| Query and modelling | Amazon Athena, dbt with 17 data tests |
| Orchestration | Apache Airflow 3, in Docker |
| Serving | FastAPI, with an API key and a cache |
| AI | Claude on Amazon Bedrock, behind a SQL guard |
| Infrastructure and checks | Terraform, GitHub Actions, pytest |
| Offline mode | DuckDB, a seeded data generator, the same dbt models and API |

## Architecture

```mermaid
flowchart TB
    air["<b>Airflow DAG</b><br/>runs steps 1 to 3<br/>3 min 23 s"]

    subgraph r1["1 · Ingest"]
        direction LR
        api[("<b>OpenFEMA API</b><br/>public flood<br/>insurance claims")]
        dl["<b>download_claims.py</b><br/>Python, paged by year<br/>81,000 rows a minute"]
        raw[("<b>S3 raw</b><br/>gzipped JSON Lines<br/>1,022,329 claims · 91 MB")]
        api --> dl --> raw
    end

    subgraph r2["2 · Clean"]
        direction LR
        glue["<b>Glue Spark job</b><br/>typed, deduplicated<br/>140 s · about $0.03 a run"]
        cur[("<b>S3 curated</b><br/>Parquet by year of loss<br/>18 files · 38 MB")]
        ath["<b>Athena</b><br/>table nfip_claims<br/>1 GB scan cap per query"]
        glue --> cur --> ath
    end

    subgraph r3["3 · Model"]
        direction LR
        dbt["<b>dbt on Athena</b><br/>3 models<br/>built and tested in 21 s"]
        tests{{"<b>17 data tests</b><br/>unique, not null,<br/>totals reconcile"}}
        marts[("<b>Marts</b><br/>loss by state and year<br/>flood events")]
        dbt --> tests --> marts
    end

    subgraph r4["4 · Serve and ask"]
        direction LR
        guard{{"<b>SQL guard</b><br/>SELECT only, one table,<br/>200-row cap"}}
        agent["<b>Claude on Bedrock</b><br/>writes the SQL<br/>one tool: run_sql"]
        fast["<b>FastAPI</b><br/>API key, cached marts<br/>2,100 requests a second"]
        you(["<b>You</b><br/>question in,<br/>answer and SQL out"])
        guard <-- "SQL · rows" --> agent
        agent <--> fast
        fast <--> you
    end

    air -.-> r1
    r1 --> r2
    r2 --> r3
    r3 <-- "checked SQL in · rows out" --> r4

    classDef source fill:#dcfce7,stroke:#16a34a,color:#052e16
    classDef compute fill:#fef3c7,stroke:#d97706,color:#451a03
    classDef store fill:#dbeafe,stroke:#2563eb,color:#172554
    classDef ai fill:#ede9fe,stroke:#7c3aed,color:#2e1065
    classDef guardrail fill:#fee2e2,stroke:#dc2626,color:#450a0a
    classDef orchestrate fill:#e0f2fe,stroke:#0284c7,color:#082f49

    class api,you source
    class dl,glue,dbt,fast compute
    class raw,cur,ath,marts store
    class agent ai
    class guard,tests guardrail
    class air orchestrate
```

Green is what goes in and comes out, amber is compute, blue is storage and
query, purple is the model, and red marks the checks: the data tests a load
must pass and the guard the model cannot bypass. Every number is measured.

The S3 buckets, the Glue job, and the Athena table and workgroup are created by
Terraform (22 resources). GitHub Actions runs the unit tests, the offline
pipeline, `terraform fmt` and `terraform validate` on every push.

## Run it offline

```bash
python -m offline.run --rows 1000000
```

```text
1,023,822 raw rows -> 1,000,000 claims (seed 7)
  generate       7.9 s
  clean          2.4 s
  dbt build      4.7 s
  reconcile      0.1 s
  raw 66.7 MB gzipped, curated 51.4 MB Parquet

  ok   claims after cleaning: 1,000,000 (expected 1,000,000)
  ok   distinct claim ids: 1,000,000 (expected 1,000,000)
  ok   total paid, in cents: 6,093,196,692,932 (expected 6,093,196,692,932)
  ok   state codes left untidy: 0 (expected 0)
  ok   dates before 1800 left in: 0 (expected 0)
  ok   claims in the state and year mart: 996,988 (expected 996,988)
  ok   mart total paid, in cents: 6,074,337,679,961 (expected 6,074,337,679,961)

reconciled: every check matches
```

No AWS account, no network, no Docker and no Spark cluster. Each AWS piece has
a local stand-in, and everything else is the same code:

| On AWS | Offline | Shared |
|---|---|---|
| OpenFEMA download | `offline/generate.py`, made-up claims | The raw layout: gzipped JSON Lines, one folder per year |
| Glue Spark job | `offline/clean.py`, DuckDB | The four cleaning rules, tested equal on both engines |
| S3 curated + Glue catalog | Parquet folders + a DuckDB view | One Parquet partition per year of loss |
| dbt on Athena | dbt on DuckDB (`--target offline`) | The three models and all 17 data tests |
| Athena behind the API | `offline/query.py` | Every API route and the dashboard |

### The data is made up, and it has an answer

`offline/generate.py` writes claims with the same fields as the FEMA feed.
Nothing in them is real: the ids, amounts, dates and storm names are generated.
The same seed always writes the same bytes, so a run can be repeated exactly.

The files carry the faults the cleaning rules exist for:

- 2% of claims also appear as an older version with a different payment
- some rows have no claim id, and some have no year of loss
- some construction dates are placeholders centuries in the past
- 3% of state codes have stray spaces and lower case

The generator knows which rows are good. It records how many claims should
survive cleaning and what they paid, in whole cents. The last step of the run
compares the pipeline's output with that record and exits with an error if one
claim or one cent differs. That is a stronger check than the AWS run can make,
where the only reference is the row count the source API reports.

### Two engines, one set of rules

The Glue job cleans with Spark; offline, DuckDB applies the same rules in SQL.
Two implementations can drift apart, so a test feeds both the same generated
rows, faults included, and fails unless every cleaned row is identical in
every column. The column mapping is compared too.

### Measured offline

14 December 2026, a 12-thread Intel Core i5-12400 running Windows 11, seed 7.
One run at each size.

| Claims | Generate | Clean | dbt build | Raw, gzipped | Curated Parquet | Reconciled |
|---|---|---|---|---|---|---|
| 1,000,000 | 7.9 s | 2.4 s | 4.7 s | 66.7 MB | 51.4 MB | Yes, to the cent |
| 10,000,000 | 73.6 s | 28.4 s | 8.6 s | 667.4 MB | 510.9 MB | Yes, to the cent |

### See it

```bash
QUERY_BACKEND=duckdb API_KEY=local-demo uvicorn api.main:app
```

Open http://127.0.0.1:8000/ and type the key. The page calls the same routes a
client would and holds no data of its own.

![The dashboard on offline data: totals for 2017, total paid by state, and the largest named events](docs/offline_dashboard.jpg)

The storm names on the page are invented, like the rest of the offline data.

## Status

| Part | State |
|---|---|
| Ingest from the OpenFEMA API | Working. Full load run into S3 |
| Cleaning rules (`glue_jobs/transforms.py`) | Working. Unit tested and run on the full dataset |
| Terraform for S3, Glue and Athena | Working. Applied; 22 resources |
| Glue job run on AWS | Working. Full dataset cleaned to Parquet |
| Athena table over the curated data | Working. Row counts checked against the source |
| Question assistant (Claude on Bedrock, text to SQL) | Working. 10 of 10 on the evaluation set |
| dbt models and tests on Athena | Working. 3 models and 17 data tests, all passing |
| Airflow DAG | Working. Two full runs, both succeeded |
| FastAPI service | Working. 14 tests, run against live data, load tested |
| Offline pipeline (`offline/`) | Working. Run at 1 and 10 million claims; both reconcile to the cent |
| Spark and DuckDB cleaning parity | Working. Tested on generated rows that carry every fault |
| Dashboard page | Working. Checked in a browser against offline data |
| Lake Formation permissions | Planned |

I update this table as each part is finished. Nothing is marked working until
I have run it.

## Measured results

First full run, 15 November 2026, region us-east-2.

| Step | Result |
|---|---|
| Ingest | 1,022,329 claims in 755 seconds (about 81,000 rows a minute), 112 files, 91 MB gzipped |
| Glue job | 140 seconds on 2 workers, 281 DPU-seconds, about $0.03 at $0.44 per DPU-hour |
| Curated output | 18 Parquet files, 38 MB, one partition per year of loss |
| Athena: count and date range over all rows | 0.7 seconds, 12.8 MB scanned |
| Athena: claims and total paid by state | 0.5 seconds, 5.9 MB scanned |
| dbt build | 3 models and 17 data tests in 21 seconds |
| Airflow run, one year reloaded | 3 min 23 s: ingest 7 s, Glue job 2 min 34 s, dbt 39 s |
| API, cached route | about 2,100 requests a second, p99 26 ms, no errors |

Checks on the output: 1,022,329 rows and 1,022,329 distinct claim ids, the
same count the API reports; years of loss 2009 to 2026; $52.7 billion paid in
total.

The first Glue run failed. A small number of claims carry a placeholder
construction date centuries in the past, which Spark will not write to Parquet.
The fix is a cleaning rule that turns any date before 1800 into null, with a
unit test for it.

## Models and data tests (dbt)

`dbt/` holds three models. They build on Athena, and unchanged on DuckDB with
`--target offline`:

| Model | Kind | What it is |
|---|---|---|
| `stg_claims` | view | One row per claim, with a paid flag, total damage and damage ratio |
| `mart_loss_by_state_year` | table | Claims, share paid, total and median paid, by state and year (967 rows) |
| `mart_flood_events` | table | Claims, states affected and total paid for each named flood event (126 rows) |

Seventeen data tests run with every build. Most are the standard ones: claim
ids are unique and present, keys are never null. Three are written for this
data: the state and year mart must add up to the staging model in both claims
and dollars, the share paid must be between 0 and 1, and a state and year may
appear only once.

```bash
export CURATED_BUCKET=<curated_bucket> ATHENA_RESULTS_BUCKET=<athena_results_bucket>
dbt build --project-dir dbt --profiles-dir dbt

# or, after an offline run
dbt build --project-dir dbt --profiles-dir dbt --target offline
```

One function differs between the engines: Athena estimates a median and DuckDB
computes one. A small macro, `approx_median`, picks the right call for the
target.

## Orchestration (Airflow)

One DAG, `flood_claims`, runs ingest, the Glue job and `dbt build` in order.
If a step fails the later ones do not run, so a failed load or a failed data
test never reaches the marts. The years to reload are a run parameter.

![The Airflow run: ingest, clean and dbt_build all succeeded in 3 min 23 s](docs/airflow_run.jpg)

```bash
scripts/make_env.sh        # writes .env with temporary AWS credentials and bucket names
docker compose up -d       # Airflow 3 at http://127.0.0.1:8080
```

Airflow runs locally in Docker. dbt is installed in its own virtual
environment inside the image, so its dependencies cannot clash with Airflow's.
The Glue step starts the job with boto3 and polls until it ends. The DAG is
set to run monthly; on AWS the same file would run on MWAA, which this project
does not use because it has a fixed monthly cost.

## HTTP API (FastAPI)

| Route | Returns |
|---|---|
| `GET /` | a dashboard page; it asks for the key and calls the routes below |
| `GET /health` | status; no key needed |
| `GET /claims/by-state?year=2017` | claims and dollars for each state in one year |
| `GET /claims/events?limit=10` | the largest named flood events by amount paid |
| `POST /ask` | a plain-English question answered by the assistant, with its SQL |

```bash
API_KEY=change-me uvicorn api.main:app
curl -H "X-API-Key: change-me" "http://127.0.0.1:8000/claims/by-state?year=2017"
```

- Every data route needs the `X-API-Key` header. Started without a key
  configured, the API refuses every request instead of running open.
- `QUERY_BACKEND=duckdb` reads the marts from the offline run's file. `/ask`
  then answers 503, because the assistant runs on Bedrock.
- Inputs are typed and bounded. A year that is not an integer from 2009 on
  never reaches Athena.
- Mart queries are cached for five minutes; the marts change once a month.
- An Athena failure comes back as a 502 with the reason, not a 500.
- `api/Dockerfile` builds a 170 MB image that runs as an unprivileged user.

### Load test

`scripts/load_test.py`, one uvicorn worker, a 12-thread Intel Core i5-12400
machine running Windows 11, the cached `/claims/by-state` route, 20,000
requests per run:

| Generators x connections | Requests a second | Median | p99 | Errors |
|---|---|---|---|---|
| 1 x 10 | 670 | 8.7 ms | 128 ms | 0 |
| 2 x 10 | 1,378 | 9.5 ms | 103 ms | 0 |
| 4 x 10 | 2,103 | 19.9 ms | 26 ms | 0 |
| 8 x 10 | 1,705 | 47.1 ms | 60 ms | 0 |

The first run looked wrong: 636 requests a second at 10 connections, falling
to 353 at 200. The health route, which does no work, fell the same way, so the
route was not the cause. Running two generators side by side doubled the
total, which showed the limit was the load generator, a single Python process,
not the API. The script now runs several generators and adds their rates. One
worker peaks at about 2,100 requests a second and drops past that as it
saturates.

What the number covers: a cached route on one machine, with the generator on
the same machine. A cache miss waits on an Athena query, and `/ask`
waits on the model and on Athena. Those are bounded by AWS, not by this
service.

## Ask the data in plain English

```bash
python -m ai.ask "Which three states had the highest total claims paid in 2017?"
```

Claude gets the table's schema and a single tool, `run_sql`. It writes a
query, the code checks and runs it, and Claude reads the rows and answers. The
answer comes back with every query that produced it, so the work can be
checked.

```mermaid
sequenceDiagram
    autonumber
    actor U as You
    participant A as agent.py
    participant C as Claude on Bedrock
    participant G as sql_guard.py
    participant Q as Athena

    U->>A: Which states had the most paid in 2017?
    A->>C: question, table schema, run_sql tool
    C-->>A: tool call with a SELECT
    A->>G: check the statement
    alt not a single read-only SELECT on nfip_claims
        G-->>A: rejected, with the reason
        A-->>C: error result, so Claude can fix the query
    else allowed
        G-->>A: statement wrapped in a 200-row cap
        A->>Q: run in the scan-capped workgroup
        Q-->>A: rows and bytes scanned
        A-->>C: rows as JSON
    end
    C-->>A: answer in plain sentences
    A-->>U: answer, plus every query that ran
```

The model is not trusted to behave. `ai/sql_guard.py` checks each statement
before it reaches Athena:

- one statement only, and it must be a SELECT
- no write or admin keywords (insert, drop, alter and so on)
- only the claims table may be read
- results are capped at 200 rows

The Athena workgroup adds its own cap of 1 GB scanned per query, and the agent
stops after six queries per question. The guard has 15 unit tests.

### Evaluation

`python -m ai.eval` asks ten questions. Each has a hand-written SQL statement
that returns the true answer, and the agent passes a question when that value
appears in its reply (numbers within 0.5%).

| Run of 15 November 2026 | |
|---|---|
| Model | Claude Sonnet 4.6 on Amazon Bedrock |
| Passed | 10 of 10 |
| Queries run | 10, one per question |
| Tokens | 27,315 input, 1,342 output: about $0.10 at $3 and $15 per million |
| Athena | 26.9 MB scanned in total |

The questions, answers and queries are in `ai/eval_results.json`.

What this does and does not show: the ten questions are single-table
aggregations, the kind this table is good for, and I wrote them. It shows the
loop and the guard work and that the schema description is enough for the model
to write correct SQL. It is not a benchmark. Three further checks by hand
behaved as intended: asked what a FEMA code means, it gave the count and said
it does not have the code's meaning; asked to delete rows, it declined; asked
for Miami home prices, it said the table does not hold that.

The first trial answer added hurricane names from the model's own knowledge.
The prompt now tells it to report only what its queries returned.

## The data

[OpenFEMA NFIP Redacted Claims, version 3](https://www.fema.gov/openfema-data-page/nfip-redacted-claims-v3):
one row per flood insurance claim, 84 fields. As of FEMA's refresh on 15
November 2026 it holds 1,022,329 claims with a date of loss from 2009 onward.
FEMA redacts it for privacy, so there are no names or street addresses.
It is public data published by FEMA. FEMA and the federal government do not
vouch for this project or for any analysis made from the data.

## Run the AWS code locally

The offline pipeline above needs none of this. These steps run the AWS
pipeline's own code, Spark included, on real FEMA data. Requires Python 3.11
and Java 17.

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Download one year of claims, about 85,000 rows for 2016
python ingest/download_claims.py --out data/raw --years 2016

# Clean it into partitioned Parquet
python glue_jobs/clean_claims.py \
    --raw_path data/raw/nfip_claims \
    --curated_path data/curated/nfip_claims

pytest -q tests
```

The question assistant needs AWS credentials and access to an Anthropic model
on Bedrock. Set `BEDROCK_MODEL_ID` to use a model other than the default.
dbt runs from its own environment: `pip install dbt-core dbt-athena`.

On Windows, Spark needs a `winutils.exe` and `hadoop.dll` that match its
Hadoop version before it can read and write local files. The tests do not
touch the file system and run without them.

## Deploy to AWS

```bash
cd terraform
terraform init
terraform apply

python ingest/download_claims.py --out s3://<raw_bucket>/raw --years 1970-2026
aws glue start-job-run --job-name flood-claims-lakehouse-clean-claims

scripts/athena_query.sh "select state, count(*) from flood_claims_lakehouse_curated.nfip_claims group by 1"
```

Credentials come from your AWS CLI profile or environment variables. None are
stored in this repository.

## Cost controls

- The Glue job runs on 2 workers, the minimum, with a 30-minute timeout.
- The Athena workgroup stops any query that would scan more than 1 GB.
- Query results are deleted after 7 days.
- Every bucket blocks public access and is encrypted.
- `terraform destroy` removes everything, including the data.

## Design choices

- **One folder per year of loss in raw.** A failed download or a corrected year
  can be reloaded on its own, and the Glue job overwrites only the partitions
  it was given.
- **Cleaning rules live apart from the Glue entry point.** `transforms.py` has
  no Glue imports, so the same code runs in a local Spark session and in CI.
- **A missing source field fails the job.** If FEMA renames or drops a field,
  the run stops with the field name, instead of writing a column of nulls.
- **Partition projection on the Athena table.** Athena works out the year
  folders from a rule, so a new year of data needs no crawler and no repair
  command.
- **The marts must reconcile.** A dbt test compares the mart's claims and
  dollars with the staging model on every build; a join or filter that drops
  rows fails the run.
- **Duplicates resolve to the latest `asOfDate`.** FEMA republishes claims as
  they are updated; the newest version of a claim wins.
- **Test data with a known answer.** The offline generator records what a
  correct pipeline must produce, so a run is judged against a number, not
  against "it finished".
- **Money is compared in whole cents.** The reconciliation sums integer cents,
  so a match means exactly equal, with no tolerance to hide a small loss.
- **The API does not know which engine is behind it.** The offline backend
  returns rows in the shape Athena does, so the routes have one code path.

## What comes next

Planned, not built. Each has a bar I can check on one machine.

- **Monthly updates instead of full reloads.** Generate a month of new and
  corrected claims on top of an existing dataset, apply only the changes, and
  reconcile the result with a full rebuild.
- **Schema drift.** Have the generator rename, drop and add fields between
  runs, and make the pipeline stop with the field name every time.
- **100 million claims on a 16 GB machine.** Find where memory runs out and
  change the cleaning step so it does not.
- **An offline scheduler.** The Airflow DAG needs Docker. A small runner with
  the same three steps, retries and a run history would not.
- **A PostgreSQL target for dbt**, so the marts can be served from a database
  server as well as a file.

## License

MIT. See [LICENSE](LICENSE).
