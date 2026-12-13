# Design decisions

Each entry: what was decided, why, and what it costs. Newest considerations are at the end.

## 1. A plain batch pipeline, no message queue

**Decision.** Airflow calls the Riksbank API and writes a file to Cloud Storage; no Pub/Sub,
no Cloud Run service.

**Why.** The source publishes once a day, about 10 rows. A queue adds components to build,
secure and pay for, without solving a problem this volume has.

**Trade-off / when to change.** With many sources or intraday data, put ingestion behind
Pub/Sub so producers and the warehouse load are decoupled and retried independently.

## 2. Airflow locally in Docker, not Cloud Composer

**Decision.** The official Airflow 3.3.2 Docker Compose setup, switched to `LocalExecutor`.

**Why.** Cost: the smallest Composer environment bills for its capacity around the clock,
hundreds of dollars a month even when idle. A laptop costs nothing. The DAG uses only standard
and Google provider operators, so it would run on Composer almost unchanged (drop
`impersonation_chain`, let the environment's service account run it).

**Trade-off.** Runs only while the laptop is on. Automatic catch-up is disabled so restarting
the laptop cannot unexpectedly queue hundreds of runs; missed dates are loaded with an explicit,
bounded backfill, which also demonstrates that runs are idempotent. `LocalExecutor` (tasks as
processes of the scheduler) replaces Celery + Redis: fewer containers, less memory, enough for
one DAG.

**Version.** Airflow 3.3.2, the latest patch of the previous minor version; 3.4.0 was only two
weeks old when the project started.

## 3. Two Riksbank calls per day: calendar + whole currency group

**Decision.** `CalendarDays/{day}/{day}`, then `Observations/ByGroup/130/{day}/{day}`.

**Why.**

- The observations endpoint answers HTTP 204 (no content) for a holiday, for a date that is
  not published *yet*, and even for a series id that doesn't exist. On its own it can't tell
  "nothing to do" from "try again later". The Riksbank's bank-day calendar settles it.
- The group endpoint returns all ~30 currencies in one call instead of one call per currency,
  and the Riksbank FAQ says the group methods don't count against the rate limit.

**Trade-off.** We download ~30 currencies to keep 10 (a few kB). Holidays aren't hard-coded
anywhere, so there is no holiday list to maintain.

**Checked against real data** (2025-01-01 to 2026-11-20, before writing the DAG): the calendar
listed 474 Swedish bank days and exactly those 474 days had rates, all 10 currencies every
day; the 19 weekday holidays had none. So "bank day ⇔ complete publication" holds for the
whole backfill range. (The interval endpoint accepts at most one year per call and answers
HTTP 400 beyond that; the DAG asks for one day at a time.)

## 4. Retryable vs. permanent errors

**Decision.** `fx/riksbank.py` raises `RetryableError` for timeouts, connection errors,
HTTP 408/429/5xx, invalid JSON, and "bank day but nothing published yet". It raises
`PermanentError` for HTTP 400/401/403/404, values that aren't numbers, and configured series
that aren't published. The DAG turns `PermanentError` into `AirflowFailException` (fail now,
no retries); everything else is retried 3 times with exponential backoff (~5, 10, 20 min).
Note: since Airflow 3, `retry_exponential_backoff` is a multiplier, so it is set to `2.0`; the
Airflow 2 style `True` now counts as 1 and would keep the delay constant.

**Why.** Retrying a wrong request only delays the alert; not retrying a rate limit turns a
blip into a failed run. A discontinued series is a real example: SEKBGNPMI (Bulgarian lev)
closed on 2025-12-30 when Bulgaria adopted the euro.

## 5. Idempotent loads: fixed file path + partition overwrite

**Decision.** One object per day at `raw/fx/date=YYYY-MM-DD/fx.ndjson`, loaded into
`raw.fx_observations$YYYYMMDD` with `WRITE_TRUNCATE`.

**Why.** The `$YYYYMMDD` decorator makes `WRITE_TRUNCATE` replace only that day's partition.
Re-running a day, by hand or through catch-up, gives exactly the same table. BigQuery also
rejects rows whose date doesn't belong to that partition, a free consistency check.

**Alternative.** Append + deduplicate later (as the staging view does, as a second safety net)
or `MERGE`. Both cost more and are harder to reason about than overwriting a partition.

## 6. Schedule semantics

**Decision.** `CronTriggerTimetable("30 17 * * 1-5", timezone="Europe/Stockholm")`,
`start_date` 2025-01-01, `catchup=False`, `max_active_runs=3`. Historical ranges use an explicit
backfill command.

**Why.** With a trigger timetable the run for Tuesday starts on Tuesday at 17:30 and its
logical date is Tuesday. With the older data-interval timetable (Airflow 2's default for cron
strings) Tuesday's run starts only at the *end* of its interval, Wednesday 17:30, and Friday's
on Monday. The DAG derives the day to load from the logical date on the Stockholm calendar in
one function (`rate_date_for`) that all tasks share. Requiring an explicit backfill keeps local
startup predictable while preserving the same historical-load behavior when requested.

**Guardrails.** `max_consecutive_failed_dag_runs=5` pauses the DAG if, say, credentials are
broken, instead of failing hundreds of backfill runs.

## 7. Only the newest run builds the marts

**Decision.** `LatestOnlyOperator` between `load_raw` and Dataform.

**Why.** A backfill creates ~500 runs. Each should load its own raw partition, but rebuilding
the marts and checking "is today's data there?" only makes sense once, for the newest run;
for older runs the check would even fail.

## 8. Incremental fact table with a lookback window

**Decision.** `fct_fx_rate_daily` is incremental with `uniqueKey (rate_date, currency_code)`
(Dataform generates a `MERGE`). Each run re-processes the 14 days before the newest date
already in the table, and reads 14 more days so `LAG()` can find the previous bank day.

**Why.** With 3 runs in parallel, a day can land in `raw` after a later day has already been
merged. Processing only "dates newer than the max" would skip it forever; the window picks it
up on the next run. The `MERGE` on the unique key makes re-processing safe.

**Trade-off.** A late row older than 14 days needs a full refresh. At this size a full
rebuild would also be fine; the incremental model is there because it is how large tables are
built, and partitioning by date + clustering by currency keeps queries cheap as data grows.

## 9. Raw value stored as text, typed in staging

**Decision.** `raw.fx_observations.value` is `STRING`; `stg_fx_rates` uses
`SAFE_CAST(value AS NUMERIC)`, guarded by a not-null assertion.

**Why.** Rates have up to 6 decimals. Text in raw keeps exactly what was published (Python
parses the JSON with `Decimal`, never `float`). `NUMERIC` is exact decimal arithmetic in
BigQuery, unlike `FLOAT64`. If a value ever isn't a number, the cast yields `NULL` and the
assertion fails loudly.

## 10. Data quality in two places

**Decision.** Dataform assertions on every model (unique keys, not-null, `rate > 0`,
complete days, known currencies, freshness), the fact table depending on the staging
assertions (`dependOnDependencyAssertions`), and a final Airflow check that today's rows
reached the fact table.

**Why.** Assertions test the data; the Airflow check tests the pipeline end to end. Two lists
of currencies exist (Python for fetching, `includes/currencies.js` for the model); the
"complete days" and "known currencies" assertions fail if they drift apart.

**Freshness.** Measured in calendar days (≤ 5), not bank days: 5 days covers a weekend plus
the longest Swedish holiday runs (Easter, Christmas, New Year) without a holiday calendar table.

## 11. Security: least privilege, no keys, no secrets in state

- Two service accounts. `airflow` writes the raw bucket and `raw` dataset, starts Dataform,
  reads `marts`. `dataform` reads `raw`, writes `staging`/`marts`/`assertions`. Roles are
  granted on the bucket, dataset or repository, not the project, wherever possible.
- **Impersonation instead of key files.** The local Airflow mounts the operator's gcloud login
  (read-only) and uses it only to mint short-lived tokens for the `airflow` account
  (`roles/iam.serviceAccountTokenCreator` on that one account). No JSON key exists that could
  leak or would need rotating.
- **Dataform strict act-as mode** is enforced by Google: whoever starts a workflow needs
  `iam.serviceAccounts.actAs` on the account it runs as, and the Dataform service agent needs
  Service Account User + Token Creator on it. All of it is in `infra/iam.tf`.
- **GitHub token.** Terraform creates the secret, and writes its value through the write-only
  argument `secret_data_wo` from an ephemeral variable. The token never appears in the
  state or plan. Only the Dataform service agent can read that one secret.
- The Riksbank key stays in the git-ignored `airflow/.env` and reaches the DAG as an Airflow
  Variable, which Airflow masks in logs. On Composer the same lookup could be backed by Secret
  Manager without code changes.

## 12. Terraform layout

- **Remote state** in a versioned GCS bucket with the GCS backend's built-in locking. The
  bucket comes from a separate `bootstrap/` stack with local state (a bucket can't hold its own
  state before it exists) and has `prevent_destroy`.
- **Partial backend config** (`backend.hcl`, git-ignored) because the bucket name contains the
  project id.
- **`disable_on_destroy = false`** on APIs: disabling APIs on destroy can break other things
  and makes rebuilds slower; unused APIs cost nothing.
- **Clean teardown:** `force_destroy` on the raw bucket, `delete_contents_on_destroy` on the
  datasets, `deletion_policy = "FORCE"` on the Dataform repository, so `terraform destroy`
  works in one go and the project can be rebuilt with one `terraform apply`.
- Everything is in one region, `europe-north1` (Finland), including the BigQuery datasets:
  no cross-region transfer, and the data stays in the EU.

## 13. Dataform project at the repository root

**Decision.** `workflow_settings.yaml`, `definitions/` and `includes/` at the repo root.

**Why.** Google Cloud Dataform requires `workflow_settings.yaml` at the root of the connected
Git repository. Keeping it at the root keeps a single repository; Dataform ignores the other
folders. The file contains a placeholder project; Airflow passes the real one at compile time
(`code_compilation_config.default_database`), and Terraform sets it for compilations started
in the Dataform UI. The same code deploys to any project.

## 14. CI without cloud credentials

**Decision.** Every pull request runs ruff, pytest, `terraform fmt` + `validate`
(`-backend=false`), Dataform compile and a DAG import test. None of them needs GCP access.
`terraform plan`/`apply` run locally.

**Next step.** Run `terraform plan` in CI and post it on the pull request, logging in with
Workload Identity Federation (GitHub's OIDC token exchanged for a short-lived GCP token), so
CI would need no stored key either.

## Deliberately left out

- Pub/Sub + Cloud Run ingestion (see 1).
- `terraform plan` in CI (see 14).
- Monthly aggregates and anomaly detection: the dashboard aggregates; anomaly detection
  (z-score of daily changes) is a possible extension.
