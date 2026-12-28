# SEK exchange-rate warehouse on GCP

A daily batch pipeline that loads the Riksbank's exchange rates for the Swedish krona against
10 currencies into BigQuery and models them for BI. All infrastructure is Terraform; Airflow
orchestrates; Dataform transforms and tests the data.

The same models are also written in dbt, with matching results:
[sek-fx-dbt](https://github.com/Paige668/sek-fx-dbt).

Personal learning project, November–December 2026.

> **Source: Sveriges Riksbank.** The rates are indicative only and must not be used for
> transactions. Derived figures in this project (such as daily % changes) are own calculations
> based on Riksbank data.

## Project results

The production backfill and end-to-end validation completed successfully:

- 4,890 exchange-rate observations across 489 Swedish bank days
- 10 currencies loaded from 2 January 2025 through 11 December 2026
- 507 historical Airflow DAG runs completed successfully
- Raw and mart row counts, date ranges, and currency coverage reconciled exactly
- All 11 Dataform data quality assertions passed
- GitHub Actions validates Python, Terraform, Dataform, and the Airflow DAG

## Dashboard

The Looker Studio report provides an interactive currency selector, date controls, a rate trend,
period summary statistics, and daily record-level detail.

![SEK exchange-rate trends in Looker Studio](docs/images/dashboard-trends.png)

![SEK exchange-rate details in Looker Studio](docs/images/dashboard-rate-details.png)

## Architecture

```mermaid
flowchart LR
    API["Riksbank SWEA API<br/>calendar + rates"]
    subgraph Laptop["Airflow 3.3 in Docker (local)"]
        DAG["fx_daily DAG<br/>weekdays 17:30 Stockholm"]
    end
    subgraph GCP["Google Cloud, europe-north1 (all Terraform)"]
        GCS[("Cloud Storage<br/>raw NDJSON per day")]
        RAW[("BigQuery raw<br/>fx_observations")]
        DF["Dataform<br/>repository"]
        STG[("staging<br/>stg_fx_rates")]
        MARTS[("marts<br/>fct + dims")]
        ASSERT[("assertions")]
    end
    GH["GitHub<br/>this repo"]
    BI["Looker Studio"]

    API -->|1 fetch| DAG
    DAG -->|2 write file| GCS
    GCS -->|3 load: overwrite day's partition| RAW
    DAG -->|4 compile + run| DF
    GH -->|SQLX from main| DF
    DF --> STG --> MARTS
    DF --> ASSERT
    DAG -->|5 check today's rows| MARTS
    MARTS --> BI
```

Each weekday at 17:30 Stockholm time (the Riksbank publishes around 16:15), the
[`fx_daily`](airflow/dags/fx_daily.py) DAG:

1. **fetch_to_gcs**: asks the Riksbank calendar whether today is a Swedish bank day; if so,
   fetches all currencies in one API call ([`fx/riksbank.py`](fx/riksbank.py)) and writes
   `gs://<project>-fx-raw/raw/fx/date=YYYY-MM-DD/fx.ndjson`.
2. **has_rates**: on Swedish holidays the remaining tasks are *skipped*, not failed.
3. **load_raw**: loads the file into that day's partition `raw.fx_observations$YYYYMMDD`,
   replacing whatever was there, so re-running a day never creates duplicates.
4. **latest_only**: during an explicit backfill only the newest run builds the marts.
5. **dataform_compile → dataform_run**: Dataform compiles this repo's `main` branch and builds
   `staging` and `marts`, then runs the data quality assertions.
6. **check_marts**: confirms the day's rates reached the fact table, one row per currency.

### Data model

| Table | Type | Grain / purpose |
| --- | --- | --- |
| `raw.fx_observations` | table (Terraform), partitioned by day | one row per series per bank day, as published |
| `staging.stg_fx_rates` | view | typed (`NUMERIC`), renamed, de-duplicated |
| `marts.fct_fx_rate_daily` | incremental table, partitioned by date, clustered by currency | one row per currency per bank day, with inverse rate and % change since the previous bank day |
| `marts.dim_currency` | table | one row per currency |
| `marts.dim_date` | table | one row per calendar day; `has_fx_rates` marks Swedish bank days |

Assertions: unique keys, not-null columns, rates > 0, every bank day complete (one row per
currency), every loaded currency described in `dim_currency`, newest rate at most 5 calendar
days old. The fact table only builds if the staging checks pass.

## Design decisions

The short version (reasons and trade-offs in [docs/decisions.md](docs/decisions.md)):

- **Idempotent loads.** One file per day at a fixed path, loaded with `WRITE_TRUNCATE` into
  that day's partition only. Running a day twice gives the same table.
- **Holidays vs. late data.** The Riksbank's own bank-day calendar decides: a holiday is a
  normal "no data" day; a bank day without rates is a retryable error.
- **Retryable vs. permanent errors.** Timeouts, HTTP 429 and 5xx are retried with growing
  delays; bad requests and unknown currencies fail at once.
- **No key files.** Two least-privilege service accounts. The local Airflow impersonates its
  account with short-lived tokens; the GitHub token reaches Secret Manager through a Terraform
  write-only argument and is never stored in the Terraform state.
- **Controlled backfills without waste.** Automatic catch-up is off so starting a laptop never
  queues hundreds of runs unexpectedly. An explicit backfill processes history 3 days at a time;
  `LatestOnlyOperator` keeps old runs from rebuilding the marts, and the incremental model
  re-processes a 14-day window so out-of-order days are still merged.
- **Local Airflow, not Cloud Composer.** Composer's smallest environment costs hundreds of
  dollars a month; the DAG would run there almost unchanged.

## Repository layout

```text
├── airflow/
│   ├── dags/fx_daily.py        # the DAG
│   ├── docker-compose.yaml     # official Airflow 3.3.2 file, adapted (LocalExecutor)
│   └── .env.example
├── fx/riksbank.py              # API client: fetch, classify errors, write NDJSON
├── tests/                      # pytest: API client (faked HTTP) and DAG structure
├── definitions/                # Dataform SQLX: sources, staging, marts, assertions
├── includes/currencies.js      # currency list used by the Dataform models
├── workflow_settings.yaml      # Dataform settings (GCP requires this at the repo root)
├── infra/
│   ├── bootstrap/              # one-time: bucket for Terraform state
│   └── *.tf                    # APIs, bucket, datasets, raw table, IAM, secret, Dataform
├── .github/workflows/ci.yml    # checks on every pull request
└── docs/                       # decisions, costs, progress, and dashboard images
```

## Running it

### Prerequisites

- A Google Cloud project with billing enabled (the free trial is enough).
- `gcloud`, Terraform ≥ 1.11, Docker with 6–8 GB of memory, Python ≥ 3.12, Node.js ≥ 20 (only to
  compile Dataform locally).
- A free Riksbank API key from <https://developer.api.riksbank.se/> (recommended: without it the
  API allows 5 calls per minute per IP address, which slows the backfill down).

### 1. Log in

```bash
gcloud auth login
gcloud config set project PROJECT_ID
gcloud auth application-default login            # credentials the local Airflow will use
gcloud auth application-default set-quota-project PROJECT_ID
```

### 2. Terraform state bucket (once)

```bash
cd infra/bootstrap
cp terraform.tfvars.example terraform.tfvars     # set project_id
terraform init
terraform apply
terraform output -raw backend_config > ../backend.hcl
```

### 3. Infrastructure

```bash
cd infra
cp terraform.tfvars.example terraform.tfvars     # set project_id and operator_member
terraform init -backend-config=backend.hcl
terraform plan
terraform apply
```

### 4. Connect Dataform to GitHub

Push this repository to GitHub. Create a fine-grained personal access token with access to this
repository only and *Contents: read and write*. Then set `github_repo_url` in
`terraform.tfvars` and apply once with the token:

```bash
TF_VAR_github_token=github_pat_... terraform apply
```

The token goes straight to Secret Manager and is not written to the state. Later applies don't
need it. To rotate it, increase `github_token_version` and pass the new token.

### 5. Run Airflow

```bash
cd airflow
cp .env.example .env    # fill in; the GCP block is printed by:
terraform -chdir=../infra output -raw airflow_env
docker compose up airflow-init
docker compose up -d
```

Open <http://localhost:8080>, then unpause `fx_daily`. Automatic catch-up is disabled: normal
weekday runs start from the latest schedule, while historical dates are loaded with the explicit
backfill command below (at most 3 runs in parallel).

### Checks (the same ones CI runs)

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
.venv/bin/ruff check . && .venv/bin/pytest
terraform -chdir=infra fmt -check -recursive
npx @dataform/cli@3.0.71 compile
.venv/bin/python -m fx.riksbank 2025-12-23   # fetch one day from the real API
```

## Operating it

- **Re-run a day:** clear its run in the Airflow UI. The file and the partition are
  overwritten; nothing is duplicated.
- **Re-load a date range** (for example after rebuilding the project):
  `docker compose run --rm airflow-cli airflow backfill create --dag-id fx_daily --from-date 2025-01-01 --to-date 2025-12-31 --reprocess-behavior completed`
- **Full refresh of the fact table** (after changing its logic, or loading days older than the
  14-day lookback window): run the workflow in the Dataform UI with *Run with full refresh*.
- **Tear down:** `terraform destroy` in `infra/` removes everything except the state bucket,
  which is protected by `prevent_destroy`. Rebuilding is one `terraform apply` (pass
  `TF_VAR_github_token` again: destroy also deleted the secret), followed by the backfill above.

## Costs

About 0 SEK per month: every service used stays within the free tier, apart from a few öre of
storage in a European region. Cloud Composer (managed Airflow) is deliberately avoided.
Details and guardrails in [docs/costs.md](docs/costs.md).
