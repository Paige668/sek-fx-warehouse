"""
### fx_daily: Riksbank SEK exchange rates into BigQuery

Runs every weekday at 17:30 Stockholm time (the Riksbank publishes around 16:15):

1. **fetch_to_gcs**: ask the Riksbank calendar whether the day is a Swedish bank day; if it
   is, fetch every currency with one API call and write NDJSON to
   `gs://<bucket>/raw/fx/date=YYYY-MM-DD/fx.ndjson`.
2. **has_rates**: on holidays there is nothing to load, so the rest of the run is *skipped*
   (not failed).
3. **load_raw**: load the file into that day's partition, `raw.fx_observations$YYYYMMDD`,
   replacing whatever was there. Running a day twice gives the same table (idempotent).
4. **latest_only**: during an explicit historical backfill, only the newest run builds the
   marts; older runs stop after loading raw.
5. **dataform_compile** and **dataform_run**: build staging and marts in Dataform and run its
   data quality assertions.
6. **check_marts**: the day's rates reached the fact table, one row per currency.

Source: Sveriges Riksbank.
"""

from __future__ import annotations

import datetime as dt
import logging
import os
from datetime import timedelta
from typing import Any

import pendulum
import requests
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator
from airflow.providers.google.cloud.operators.dataform import (
    DataformCreateCompilationResultOperator,
    DataformCreateWorkflowInvocationOperator,
)
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.providers.standard.operators.latest_only import LatestOnlyOperator
from airflow.providers.standard.operators.python import PythonOperator, ShortCircuitOperator
from airflow.sdk import DAG, CronTriggerTimetable, Variable
from airflow.sdk.exceptions import AirflowFailException

from fx import riksbank

log = logging.getLogger(__name__)

LOCAL_TZ = "Europe/Stockholm"


def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(
            f"Environment variable {name} is not set. Copy airflow/.env.example to "
            "airflow/.env and fill it in (see README, 'Run Airflow')."
        )
    return value


# Settings come from airflow/.env (see .env.example). Reading environment variables at parse
# time is cheap and needs no database access, unlike Variable.get() at the top of a DAG file.
PROJECT_ID = _require_env("GCP_PROJECT_ID")
REGION = os.environ.get("GCP_REGION", "europe-north1")
RAW_BUCKET = _require_env("FX_RAW_BUCKET")
DATAFORM_REPOSITORY_ID = os.environ.get("DATAFORM_REPOSITORY_ID", "sek-fx-warehouse")

# Every Google call is made *as* this service account. The containers hold your gcloud login
# (Application Default Credentials), which may only mint short-lived tokens for this account;
# there is no service account key file anywhere. On Cloud Composer you would drop this and let
# the environment's own service account run the tasks.
AIRFLOW_SA = _require_env("AIRFLOW_SA_EMAIL")

RAW_TABLE = f"{PROJECT_ID}.raw.fx_observations"
FACT_TABLE = f"{PROJECT_ID}.marts.fct_fx_rate_daily"


def rate_date_for(dag_run: Any) -> dt.date:
    """The day whose rates this run loads: the run's date on the Stockholm calendar.

    With CronTriggerTimetable the logical date *is* the trigger time (e.g. Tuesday 17:30
    Stockholm), so the run loads that same day's rates. With the older data-interval timetable,
    Tuesday's run would only start on Wednesday 17:30 and Friday's on Monday.
    Airflow stores times in UTC, so convert before taking the date. Manual runs in Airflow 3
    may have no logical date; then the time the run was scheduled for is used.
    """
    when = dag_run.logical_date or dag_run.run_after
    return pendulum.instance(when).in_timezone(LOCAL_TZ).date()


def raw_object_for(dag_run: Any) -> str:
    return riksbank.gcs_object_name(rate_date_for(dag_run))


def fetch_to_gcs(dag_run: Any) -> int:
    """Fetch the day's rates and write them to GCS. Returns the number of rows written."""
    day = rate_date_for(dag_run)
    api_key = Variable.get("riksbank_api_key", default=None) or None
    client = riksbank.RiksbankClient(api_key=api_key)

    try:
        observations = riksbank.fetch_daily_rates(day, client=client)
    except riksbank.PermanentError as exc:
        # A bad request or an unknown series won't fix itself: fail now, skip the retries.
        raise AirflowFailException(str(exc)) from exc
    # riksbank.RetryableError is not caught: Airflow retries the task with growing delays.

    if not observations:
        log.info("%s is not a Swedish bank day: nothing to load", day)
        return 0

    object_name = riksbank.gcs_object_name(day)
    GCSHook(impersonation_chain=AIRFLOW_SA).upload(
        bucket_name=RAW_BUCKET,
        object_name=object_name,
        data=riksbank.to_ndjson(observations),
        mime_type="application/x-ndjson",
    )
    log.info("Wrote %d rates for %s to gs://%s/%s", len(observations), day, RAW_BUCKET, object_name)
    return len(observations)


def has_rates(ti: Any) -> bool:
    """False on non-bank days: ShortCircuitOperator then skips the rest of this run."""
    return (ti.xcom_pull(task_ids="fetch_to_gcs") or 0) > 0


def notify_failure(context: dict[str, Any]) -> None:
    """Called once a task has failed for good (after its retries).

    Always logs one clear line; also posts it to ALERT_WEBHOOK_URL (Slack/Teams-style incoming
    webhook) when that is set in airflow/.env.
    """
    ti = context["task_instance"]
    message = (
        f"fx_daily failed: task {ti.task_id}, run {context['run_id']}, "
        f"attempt {ti.try_number}: {context.get('exception')}"
    )
    log.error(message)
    webhook = os.environ.get("ALERT_WEBHOOK_URL")
    if webhook:
        try:
            requests.post(webhook, json={"text": message}, timeout=10).raise_for_status()
        except requests.RequestException:
            log.exception("Could not send the failure alert to ALERT_WEBHOOK_URL")


default_args = {
    "owner": "data-engineering",
    # Retries with growing waits (about 5, 10, 20 minutes) cover a late publication, a rate
    # limit or a short outage. Permanent errors skip them (AirflowFailException above).
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    # Since Airflow 3 this is a multiplier: 2.0 doubles the wait each time. The Airflow 2
    # style `True` would now count as 1, i.e. the same 5 minutes every time.
    "retry_exponential_backoff": 2.0,
    "max_retry_delay": timedelta(minutes=30),
    "on_failure_callback": notify_failure,
}

with DAG(
    dag_id="fx_daily",
    description="Riksbank SEK FX rates -> GCS -> BigQuery raw -> Dataform marts",
    doc_md=__doc__,
    # 17:30 Stockholm time on weekdays, daylight saving time included. Swedish holidays are
    # handled inside fetch_to_gcs (Riksbank calendar), not in the cron expression.
    schedule=CronTriggerTimetable("30 17 * * 1-5", timezone=LOCAL_TZ),
    start_date=pendulum.datetime(2025, 1, 1, tz=LOCAL_TZ),
    # Keep automatic catchup off so starting local Airflow does not enqueue the full history.
    # Historical dates are loaded explicitly with the documented backfill command.
    catchup=False,
    # At most 3 days in parallel: fast enough for the backfill, gentle on the Riksbank API.
    max_active_runs=3,
    # If credentials or config are broken, stop after 5 failed runs instead of failing
    # hundreds of backfill runs one after another.
    max_consecutive_failed_dag_runs=5,
    dagrun_timeout=timedelta(hours=2),
    default_args=default_args,
    # Templates below use {{ rate_date(dag_run) }}, the same function fetch_to_gcs uses, so
    # every task agrees on which day the run is about.
    user_defined_macros={"rate_date": rate_date_for, "raw_object": raw_object_for},
    tags=["fx", "riksbank", "bigquery", "dataform"],
) as dag:
    fetch = PythonOperator(
        task_id="fetch_to_gcs",
        python_callable=fetch_to_gcs,
        execution_timeout=timedelta(minutes=10),
    )

    check_has_rates = ShortCircuitOperator(
        task_id="has_rates",
        python_callable=has_rates,
    )

    load_raw = GCSToBigQueryOperator(
        task_id="load_raw",
        project_id=PROJECT_ID,
        bucket=RAW_BUCKET,
        source_objects=["{{ raw_object(dag_run) }}"],
        # "$YYYYMMDD" targets one partition. With WRITE_TRUNCATE only that day is replaced,
        # never the whole table; BigQuery also rejects rows that belong to another day.
        destination_project_dataset_table=(
            RAW_TABLE + "${{ rate_date(dag_run).strftime('%Y%m%d') }}"
        ),
        source_format="NEWLINE_DELIMITED_JSON",
        write_disposition="WRITE_TRUNCATE",
        # Terraform owns the table and its schema: never create it, never infer a schema.
        create_disposition="CREATE_NEVER",
        autodetect=None,
        # Match the Terraform-owned table definition. The partition decorator still limits
        # WRITE_TRUNCATE to this run's date; these settings tell BigQuery that the existing
        # table is column-partitioned and clustered rather than ingestion-time partitioned.
        time_partitioning={"type": "DAY", "field": "rate_date"},
        cluster_fields=["series_id"],
        location=REGION,
        impersonation_chain=AIRFLOW_SA,
        execution_timeout=timedelta(minutes=15),
    )

    latest_only = LatestOnlyOperator(task_id="latest_only")

    dataform_compile = DataformCreateCompilationResultOperator(
        task_id="dataform_compile",
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=DATAFORM_REPOSITORY_ID,
        compilation_result={
            "git_commitish": "main",
            # workflow_settings.yaml only has a placeholder project; inject the real one.
            "code_compilation_config": {"default_database": PROJECT_ID},
        },
        impersonation_chain=AIRFLOW_SA,
        execution_timeout=timedelta(minutes=10),
    )

    dataform_run = DataformCreateWorkflowInvocationOperator(
        task_id="dataform_run",
        project_id=PROJECT_ID,
        region=REGION,
        repository_id=DATAFORM_REPOSITORY_ID,
        workflow_invocation={
            "compilation_result": "{{ ti.xcom_pull(task_ids='dataform_compile')['name'] }}",
        },
        # Wait for the workflow to finish, so a failed model or assertion fails this task.
        asynchronous=False,
        impersonation_chain=AIRFLOW_SA,
        execution_timeout=timedelta(minutes=30),
    )

    check_marts = BigQueryCheckOperator(
        task_id="check_marts",
        project_id=PROJECT_ID,
        # Passes only if the single value returned is TRUE.
        sql="""
            SELECT COUNT(*) = {{ params.currencies }}
            FROM `{{ params.fact_table }}`
            WHERE rate_date = DATE '{{ rate_date(dag_run).isoformat() }}'
        """,
        params={"currencies": len(riksbank.DEFAULT_SERIES), "fact_table": FACT_TABLE},
        use_legacy_sql=False,
        location=REGION,
        impersonation_chain=AIRFLOW_SA,
        execution_timeout=timedelta(minutes=10),
    )

    (
        fetch
        >> check_has_rates
        >> load_raw
        >> latest_only
        >> dataform_compile
        >> dataform_run
        >> check_marts
    )
