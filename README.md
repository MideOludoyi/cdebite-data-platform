# CDEBite data platform

CDEBite is an on-demand food delivery platform in Lisbon, Porto, Braga and Coimbra. Its order, payment, telemetry and commercial data live in separate systems, so leadership cannot explain the margin on an order, the cause of a late delivery or whether a promotion brings customers back. This project brings every source into one tested warehouse and answers those questions.

**What runs today.** Airflow extracts all twelve source tables into a private S3 Parquet lake, loads them into Redshift Serverless with reconciled counts and an audit ledger, and rebuilds 35 dbt models guarded by 113 tests (148 checks, all passing). One Docker image carries the pipeline code, DAG and dbt project. GitHub Actions lints and tests every push and publishes the image to Amazon ECR from `main` through OIDC. Terraform manages the AWS and Google Cloud resources, with remote state in S3.

**Management presentation:** [PDF](docs/cdebite-presentation.pdf) (18 slides) · [HTML version](docs/cdebite-presentation.html) (download it and open it in a browser; use the arrow keys to move between slides).

[Architecture](#architecture) · [Tools](#choice-of-tools-and-technology) · [Structure](#project-structure) · [Guarantees](#pipeline-guarantees) · [Models](#warehouse-models) · [Run it](#run-it-locally) · [Evidence](#evidence) · [Insights](#insights-and-recommendations) · [Costs](#costs-and-cleanup)

## Architecture

```mermaid
flowchart LR
    subgraph sources["Sources"]
        pg[("Supabase PostgreSQL<br/>6 tables")]
        feeds[("Institute S3<br/>app events, GPS pings")]
        sheets[("Google Sheets<br/>4 private trackers")]
    end

    subgraph runner["Airflow in Docker Compose, acting as the runner IAM role"]
        extract["Extract tasks<br/>one per table"]
        load["Load tasks<br/>COPY, reconcile, ledger"]
        dbt["dbt build<br/>models and tests"]
    end

    subgraph aws["AWS eu-central-1, provisioned with Terraform"]
        lake[("S3 lake<br/>raw/, manifests/, load/")]
        warehouse[("Redshift Serverless<br/>landing, audit, analytics")]
        secrets["SSM Parameter Store<br/>Secrets Manager"]
        alerts["SNS email alerts"]
        ecr[("ECR image")]
    end

    pg --> extract
    feeds --> extract
    sheets --> extract
    extract --> lake
    lake --> load --> warehouse
    warehouse --> dbt --> warehouse
    secrets -. logins at run time .-> runner
    runner -. final failure .-> alerts
    github["GitHub Actions"] -- OIDC --> ecr
```

| Layer | What happens |
|---|---|
| Extract | Each source table becomes an immutable batch in `raw/` with a JSON manifest written last: window, row counts, file checksums, source objects, recorded schema and run ID. |
| Load | Accepted files are copied to `load/`, staged with a Redshift `COPY` manifest, counted, then merged into `landing` in one transaction that also writes `audit.batch_loads`. |
| Transform | dbt builds `analytics_staging` views (cleaned, deduplicated, current version), `analytics_intermediate` views (order-grain summaries) and `analytics_marts` tables (facts, dimensions and business marts). |
| Orchestrate | `cdebite_pipeline` runs daily at 00:00 UTC with 26 tasks: a window, an extract and load per table, then `dbt build`. |

**Target production design.** The original plan ran the same Compose stack on one EC2 instance inside the project VPC, with a private warehouse reachable only from that host. AWS declined instance launches for this new account in December 2026, so Terraform keeps the runner behind `enable_runner = false` and the stack runs on my Mac. Setting the variable to `true` restores the EC2 design.

[![Target production design with an EC2 runner](docs/cdebite-architecture.jpg)](docs/cdebite-architecture.jpg)

[Full-size target design](docs/cdebite-architecture.jpg) · [Editable Excalidraw source](docs/cdebite-architecture.excalidraw)

## Choice of tools and technology

| Need | Choice | Why |
|---|---|---|
| Raw storage | S3 with Parquet | Durable, cheap and read by Redshift `COPY` directly. Conditional writes (`IfNoneMatch`) plus SHA-256 checksums make every batch write-once. |
| PostgreSQL extraction | Python, psycopg 3, PyArrow | One read-only `REPEATABLE READ` snapshot per window, server-side cursor, explicit Arrow types and TLS verified against the Supabase CA. |
| Feed extraction | Boto3 | The feeds total 14 MB across 62 files, so Spark would add cost without benefit. Original bytes are copied after a schema check. |
| Sheets extraction | Sheets API with a service account | Cells are captured exactly as displayed, including formatting noise. A reader with no project roles sees only the four shared files. |
| Warehouse | Redshift Serverless, 4 RPU base | Pay per second of use, no idle cluster, and native Parquet `COPY` from the lake in the same region. Daily usage limits alert at 4 RPU-hours and stop user queries at 8. |
| Load control | Redshift Data API | Each stage and merge runs as one transaction over HTTPS with IAM, so the loader needs no database driver or open port. |
| Transformation | dbt Core 1.12 with dbt-redshift | Versioned SQL, tests beside the models and a build order that stops downstream models when a test fails. dbt runs in its own virtual environment because its dependencies conflict with Airflow's. |
| Orchestration | Apache Airflow 3.4, LocalExecutor, PostgreSQL metadata | Retries with exponential backoff, failure callbacks and task groups, at single-host scale. |
| Packaging | Docker on the official Airflow image | One image holds the `cdebite` package, the DAG, the dbt project and the Supabase CA. `.dockerignore` allows listed file types only. |
| CI/CD | GitHub Actions, OIDC to AWS | Ruff, pytest, `dbt parse` and Terraform checks on every push. Publishing assumes a role trusted only for this repository's `main`, so no AWS keys are stored. |
| Infrastructure | Terraform, S3 backend with locking | AWS: lake, IAM, VPC and S3 endpoint, Redshift, ECR, OIDC, SNS. Google Cloud: project, APIs and the Sheets reader. |
| Alerts | Amazon SNS email | Names the DAG, task, run and attempt only. Error text can quote data, so it stays in the task log. |

## Project structure

```text
.
├── dags/cdebite_pipeline.py        Airflow DAG: window, extract and load per table, dbt build
├── src/cdebite/
│   ├── lake_batch.py               Batch identity, write-once S3 objects, manifests
│   ├── extract_postgres.py         Supabase windows to Parquet (postgres_batch.py, postgres_source.py)
│   ├── extract_s3.py               Feed partition days copied as revised day batches
│   ├── extract_sheets.py           Tracker snapshots through the Sheets API
│   ├── redshift_load.py            COPY staging, reconciliation, merge and ledger (load_redshift.py CLI)
│   ├── redshift_data.py            Redshift Data API runner
│   ├── run_dbt.py                  Starts dbt with the warehouse login read at run time
│   ├── schedule.py, alerts.py      Window planning and SNS failure alerts
│   └── profile_*.py                Source profilers used before modelling
├── dbt/
│   ├── models/staging/             13 views: types, cleaning, current versions
│   ├── models/intermediate/        7 views: order-grain payments, lines, commission, courier pay, refunds
│   ├── models/marts/               15 tables: facts, dimensions and business marts
│   ├── tests/                      Singular reconciliation and consistency tests
│   └── analyses/profile_sheets.sql Cell shapes without content
├── warehouse/sql/                  Versioned landing and audit DDL
├── infra/bootstrap/                Encrypted, versioned, locked Terraform state bucket
├── infra/platform/                 AWS resources
├── infra/google/                   Google Cloud project and Sheets reader
├── tests/                          94 unit tests with fakes, no cloud access
├── docs/source-contracts.md        What each source row means and how it changes
├── Dockerfile, docker-compose.yml  Pipeline image and local Airflow stack
└── .github/workflows/ci-cd.yml     CI on every push, CD from main
```

## Pipeline guarantees

| Practice | How the pipeline delivers it |
|---|---|
| Idempotency | A batch ID is derived from source, table, UTC window and revision. Replaying a window reuses the committed manifest and ledger row, so nothing is extracted or loaded twice. |
| Incremental processing | A scheduled run covers its day plus the previous day. Supabase tables filter on `updated_at` (or `created_at` for couriers and order lines), and staging keeps the latest version per key. |
| Late-arriving partitions | Each feed partition day is its own batch. If a day's file list changes, the next run publishes the next revision, and staging keeps only the latest revision per day. |
| Reconciliation | Every load compares manifest, staged and landing rows before committing. dbt tests check that each staging model keeps one row per landed key and that marts carry every order and euro. |
| Retries | Two retries with exponential backoff from one minute. Retries resume safely because committed batches are reused. |
| Failure alerts | After the last attempt, an SNS email names the DAG, task, run and attempt. |
| Quality gates | `dbt build` skips models downstream of a failing test, so a broken input never reaches the marts. |
| Secrets | Logins live in SSM SecureStrings and the Redshift-managed secret, read into memory at run time. They never enter Git, the image, Terraform state, logs or XCom. |

## Warehouse models

| Domain | Models | Answers |
|---|---|---|
| Orders | `fct_orders`, `mart_daily_orders`, `dim_customers`, `dim_restaurants`, `dim_couriers` | Volume, status, Lisbon business dates, customer order sequences |
| Profitability | `mart_order_economics`, `mart_profitability_summary`, `int_order_commission`, `int_order_courier_cost`, `int_order_refunds` | Contribution per order: commission and delivery fee, less discounts, courier pay and approved refunds |
| Delivery | `mart_delivery_performance`, `mart_courier_telemetry`, `mart_courier_shift_utilisation` | Acceptance, preparation and transit time by city, cuisine and hour; courier speed; shift utilisation |
| Payments | `fct_payments`, `mart_payment_reliability` | Failure and retry recovery rates by method |
| Marketing | `mart_promo_performance`, `mart_promo_compliance`, `mart_app_funnel` | Repeat orders after a promotion, campaign rule compliance, funnel progression |

Cleaning rules come from aggregate profiles of the landed data, not assumptions: upper-cased promo codes, lower-cased emails and statuses, `#` and upper case removed from ticket order IDs, one-digit hours parsed, and personal contact details dropped before the marts. GPS receipts follow the [documented rule](docs/source-contracts.md#gps-receipts-and-observations): 80,073 receipts reconcile to 79,241 accepted pings, 832 repeat receipts and 0 rejections.

## Run it locally

Prerequisites: Docker, the AWS CLI with the `dpe-org-admin` and `cde-source` profiles, `jq`, Terraform 1.10 or later and the Google Cloud CLI.

1. Create the state bucket with `infra/bootstrap`, then run `terraform -chdir=infra/platform init -backend-config="bucket=<state bucket>"` and `apply`. Repeat for `infra/google` after signing in with `gcloud auth application-default login`. A project created through the API starts with no services, so enable `serviceusage.googleapis.com` and `cloudresourcemanager.googleapis.com` with `gcloud` once before its first full apply. Each configuration reads an ignored `terraform.tfvars`.
2. Store three SecureStrings: `/cdebite/source/supabase` and `/cdebite/source/s3-reader` copy the institute's read-only credentials, and `/cdebite/source/sheets` holds the Sheets reader's key with the four spreadsheet IDs. Share each tracker with the reader as Viewer.
3. Copy `.env.example` to `.env` (mode 600) and fill in the bucket, secret ARN, topic ARN, warehouse host and generated Airflow secrets.
4. Sign in and start the stack:

```sh
aws sso login --profile dpe-org-admin
docker compose up -d
docker compose exec airflow-scheduler airflow dags unpause cdebite_pipeline
docker compose exec airflow-scheduler airflow dags trigger cdebite_pipeline \
  -c '{"start": "2026-10-01T00:00:00Z", "end": "2026-11-02T00:00:00Z"}'
```

The UI is at `http://localhost:8080`, bound to this machine only. Containers assume the least-privilege runner role through your SSO session, so an expired session shows as `TokenRetrievalError` until `aws sso login` is repeated.

Run the checks that CI runs, after `python3.12 -m venv .venv && .venv/bin/pip install -e ".[dev]" -c constraints-dev.txt` and a separate `.venv-dbt` from `dbt/requirements.txt`:

```sh
.venv/bin/ruff check src tests dags && .venv/bin/python -m pytest -q
.venv-dbt/bin/dbt parse --project-dir dbt --profiles-dir dbt
terraform fmt -check -recursive infra
```

## Evidence

All runs were recorded on 26 December 2026 in local Airflow. The DAG was called `cdebite_orders` until it grew beyond the orders table and became `cdebite_pipeline`.

![Airflow run list with the backfills, the failure demo and its recovery](docs/evidence/airflow-runs.png)

| Run | Result |
|---|---|
| `supabase_backfill_1` | Six tables committed and loaded with equal manifest, staged and landing counts: order_items 38,754, payments 17,327, orders 15,500, users 2,000, couriers 150, restaurants 120 |
| `feeds_backfill_1` | 31 day batches per feed: 77,490 app events and 80,073 GPS receipts. A transient AWS signature error was retried, and the third attempt reused 28 committed days and loaded the last 3. `dbt_build` then failed on all three attempts because Redshift refuses `SUBSTR()` in views, so the run is red and SNS sent the alert below. After the fix to `SUBSTRING`, dbt passed on the loaded data. |
| `sheets_backfill_1` | All four trackers returned `403 PERMISSION_DENIED` because they were not yet shared with the reader, so loads and dbt were skipped |
| `sheets_backfill_2` | After sharing, four tracker snapshots: 3,472 shifts, 5 promotions, 240 contracts, 662 tickets. Supabase and feed batches were reused and `dbt_build` passed. |
| `failure_demo_1` | An inverted window failed on attempts 1 to 3, downstream tasks were skipped, and the SNS email arrived with identifiers only |
| `recovery_demo_1` | The corrected window reused every committed batch and succeeded |
| Overlap test | Loading the same orders in two overlapping batches left exactly one current row per order |
| `dbt build` | `PASS=148 WARN=0 ERROR=0` across 35 models and 113 tests |
| CI/CD | Every check passed and each push to `main` published a commit-tagged `linux/amd64` image to ECR |

The failure alert names the DAG, task, run and attempt, and leaves the cause in the task log:

![SNS failure alert for dbt_build in feeds_backfill_1](docs/evidence/failure-alert.png)

## Insights and recommendations

October 2026, 15,500 orders, 12,402 delivered.

1. **Every cancellation is a failed payment.** All 1,098 cancelled orders are unpaid and every unpaid order was cancelled. About 17% of payment attempts fail on every method, but retries recover 90.7% (card) to 94.1% (bank transfer). *Prompt a retry with an alternative method before cancelling.*
2. **Couriers, not kitchens, drive delivery time.** Transit takes about 25 minutes in every city against 16.6 to 18.7 minutes of preparation, and speed is flat across all 24 hours. Lisbon is fastest end to end (46.7 minutes) because of faster preparation. Tacos are slowest (49.0 minutes) with the most cancellations (8.4%). *Target courier routing and pickup handover rather than peak staffing.*
3. **Contribution is about EUR 9.38 per delivered order** (EUR 116,349 in October): commission EUR 184,761 plus delivery fees EUR 43,267, less discounts EUR 20,863, courier time EUR 77,224 and approved refunds EUR 13,592. Lisbon earns least per order (EUR 8.82) and 15% of orders lose money. *Review Lisbon commission rates and refund drivers: cold food leads the 662 tickets.*
4. **The shift tracker cannot be trusted as payroll yet.** Only 19% of deliveries fall inside a recorded shift, and recorded shifts are worth about EUR 292,000 against EUR 14,000 of delivery time (3 to 6% utilisation). *Reconcile the tracker with payroll before acting. If it is accurate, idle pay outweighs contribution.*
5. **Checkout does not enforce campaign rules.** 1,901 orders used a city-restricted code outside its city, about 125 were below the EUR 12 minimum, fixed EUR 5 codes gave more than EUR 5 and 15% codes gave less. Promo orders are followed by another order 85 to 89% of the time against 87.1% without a code. *Enforce eligibility at checkout before judging which promotions work.*
6. **The app feed records only converting sessions.** All 15,500 sessions end in an order, so drop-off cannot be measured. *Instrument abandoned sessions; Android also showed four orders missing earlier events.*

## Security and privacy

- Raw customer data, GPS coordinates and credentials never enter Git, the image or logs. Marts carry no names, emails, phone numbers or coordinates.
- The runner role can list and conditionally write lake prefixes, read three named parameters and the warehouse secret, run Data API statements and publish alerts. A test confirmed it is refused `ListBuckets`.
- The warehouse endpoint is public but its security group admits only my Mac's public address (`/32`) on port 5439, and Redshift requires TLS. Removing `operator_cidr` and applying makes it private again.
- Git history uses a GitHub noreply address, and a full-history scan found no account IDs, keys or spreadsheet IDs.

## Costs and cleanup

The platform is billed by use in `eu-central-1`. Redshift Serverless charges while queries run (a 60-second minimum at 4 RPUs is about USD 0.03). The warehouse's public IPv4 address costs about USD 0.005 per hour. Storage for a few hundred MB of lake data, the warehouse, the managed secret and commit-tagged ECR images of about 0.8 GB each adds a few dollars a month. The SSM Standard parameters, SNS, IAM, GitHub Actions for a public repository and the Google project cost nothing. Local Airflow runs on my Mac at no cloud cost.

After the course:

1. `docker compose down -v` stops Airflow and removes its local volumes.
2. Delete `/cdebite/source/supabase`, `/cdebite/source/s3-reader` and `/cdebite/source/sheets`, and the reader's service account key.
3. `terraform -chdir=infra/google destroy` deletes the Google project.
4. Empty the lake and ECR repository, then `terraform -chdir=infra/platform destroy`. Destroy `infra/bootstrap` last.

## Known limitations

- The pipeline uses the Redshift admin login. A dedicated dbt user with schema grants is the next hardening step.
- Discounts are assumed to be funded by CDEBite and payment processing fees are unknown, so contribution excludes them.
- Contracts treat end dates as inclusive, and courier pay is costed by the pickup-to-delivery time each order used.
- A Redshift usage CloudWatch alarm is not yet in place. The daily usage limits and an AWS budget cap the exposure.
