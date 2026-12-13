"""DAG integrity tests: the DAG file imports cleanly and has the intended shape.

These need Airflow installed, so they are skipped in the plain Python job and run in the
"Airflow DAG" CI job (which installs apache-airflow 3.3.2, as in the Docker image).
"""

from __future__ import annotations

import datetime as dt
import importlib.util
import itertools
from pathlib import Path
from types import SimpleNamespace

import pytest

# "airflow.sdk", not "airflow": this repo has an airflow/ folder that Python would happily
# import as an empty namespace package when the real Airflow isn't installed.
pytest.importorskip("airflow.sdk", reason="Airflow is not installed")

DAG_FILE = Path(__file__).resolve().parents[1] / "airflow" / "dags" / "fx_daily.py"
AIRFLOW_SA = "airflow@test-project.iam.gserviceaccount.com"
EXPECTED_ORDER = [
    "fetch_to_gcs",
    "has_rates",
    "load_raw",
    "latest_only",
    "dataform_compile",
    "dataform_run",
    "check_marts",
]


@pytest.fixture(scope="module")
def dag_module():
    with pytest.MonkeyPatch.context() as mp:
        mp.setenv("GCP_PROJECT_ID", "test-project")
        mp.setenv("FX_RAW_BUCKET", "test-project-fx-raw")
        mp.setenv("AIRFLOW_SA_EMAIL", AIRFLOW_SA)
        spec = importlib.util.spec_from_file_location("fx_daily", DAG_FILE)
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        yield module


def test_tasks_run_in_the_intended_order(dag_module):
    dag = dag_module.dag
    assert sorted(dag.task_ids) == sorted(EXPECTED_ORDER)
    for upstream, downstream in itertools.pairwise(EXPECTED_ORDER):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}


def test_schedule_requires_an_explicit_backfill(dag_module):
    dag = dag_module.dag
    assert type(dag.timetable).__name__ == "CronTriggerTimetable"
    assert dag.catchup is False
    assert dag.max_active_runs == 3


def test_every_task_retries_with_growing_delays_and_alerts(dag_module):
    for task in dag_module.dag.tasks:
        assert task.retries == 3, task.task_id
        # A multiplier in Airflow 3: 2.0 doubles the delay; True would mean 1 (no growth).
        assert task.retry_exponential_backoff == 2.0, task.task_id
        assert task.on_failure_callback, task.task_id


def test_google_tasks_impersonate_the_airflow_service_account(dag_module):
    google_tasks = [t for t in dag_module.dag.tasks if hasattr(t, "impersonation_chain")]
    assert {t.task_id for t in google_tasks} == {
        "load_raw",
        "dataform_compile",
        "dataform_run",
        "check_marts",
    }
    assert all(t.impersonation_chain == AIRFLOW_SA for t in google_tasks)


def test_raw_load_overwrites_a_single_partition(dag_module):
    load = dag_module.dag.get_task("load_raw")
    assert load.write_disposition == "WRITE_TRUNCATE"
    assert load.create_disposition == "CREATE_NEVER"
    assert load.destination_project_dataset_table.startswith("test-project.raw.fx_observations$")
    assert load.time_partitioning == {"type": "DAY", "field": "rate_date"}
    assert load.cluster_fields == ["series_id"]


@pytest.mark.parametrize(
    ("logical_date", "run_after", "expected"),
    [
        # 17:30 in Stockholm is 16:30 UTC in winter...
        (dt.datetime(2025, 12, 23, 16, 30, tzinfo=dt.UTC), None, dt.date(2025, 12, 23)),
        # ...and 15:30 UTC in summer (daylight saving time).
        (dt.datetime(2025, 6, 23, 15, 30, tzinfo=dt.UTC), None, dt.date(2025, 6, 23)),
        # A manual run without a logical date: 23:30 UTC is already the next day in Stockholm.
        (None, dt.datetime(2025, 12, 23, 23, 30, tzinfo=dt.UTC), dt.date(2025, 12, 24)),
    ],
)
def test_rate_date_is_the_stockholm_calendar_date(dag_module, logical_date, run_after, expected):
    run = SimpleNamespace(logical_date=logical_date, run_after=run_after)
    assert dag_module.rate_date_for(run) == expected
