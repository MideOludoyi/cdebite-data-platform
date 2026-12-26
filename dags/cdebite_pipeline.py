"""Extract changed source rows to the lake, load them into Redshift and rebuild dbt.

Each run covers one UTC window. A scheduled run reads its interval plus the
previous day, so late updates reach a batch. A manual run can name any window
with the start and end parameters. Replaying a window reuses its committed
batches and ledger rows, so retries and reruns are safe.
"""

from datetime import UTC, datetime, timedelta

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Param, TaskGroup, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

from cdebite.alerts import notify_failure
from cdebite.postgres_batch import WINDOW_TABLES
from cdebite.schedule import plan_window

# Compose supplies every setting through the container environment.
EXTRACT = (
    'python -m cdebite.extract_postgres --table "$TABLE"'
    ' --start "$WINDOW_START" --end "$WINDOW_END"'
    ' --region "$AWS_REGION" --parameter "$CDEBITE_SOURCE_PARAMETER"'
    ' --schema "$CDEBITE_SOURCE_SCHEMA" --ca-file "$CDEBITE_SOURCE_CA_FILE"'
    ' --bucket "$CDEBITE_LAKE_BUCKET" --run-id "$AIRFLOW_CTX_DAG_RUN_ID"'
)
LOAD = (
    'python -m cdebite.load_redshift --table "$TABLE"'
    ' --start "$WINDOW_START" --end "$WINDOW_END"'
    ' --bucket "$CDEBITE_LAKE_BUCKET" --workgroup "$CDEBITE_WORKGROUP"'
    ' --database "$CDEBITE_DATABASE" --secret-arn "$CDEBITE_WAREHOUSE_SECRET_ARN"'
)


@dag(
    dag_id="cdebite_pipeline",
    # "@daily" gives Airflow 3 runs a zero-length interval. This keeps whole days.
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2026, 10, 2, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    doc_md=__doc__,
    tags=["cdebite"],
    default_args={
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "retry_exponential_backoff": True,
        "execution_timeout": timedelta(minutes=20),
        "on_failure_callback": notify_failure,
    },
    params={
        "start": Param(
            None,
            type=["null", "string"],
            description="Inclusive UTC start, such as 2026-10-01T00:00:00Z",
        ),
        "end": Param(
            None,
            type=["null", "string"],
            description="Exclusive UTC end, such as 2026-11-02T00:00:00Z",
        ),
    },
)
def cdebite_pipeline():
    @task(multiple_outputs=True)
    def choose_window(params=None, data_interval_start=None, data_interval_end=None):
        return plan_window(
            params.get("start"),
            params.get("end"),
            data_interval_start,
            data_interval_end,
        )

    window = choose_window()
    # Passing the window as variables keeps it out of the shell command text.
    window_env = {"WINDOW_START": window["start"], "WINDOW_END": window["end"]}

    build = BashOperator(
        task_id="dbt_build",
        bash_command="python -m cdebite.run_dbt build",
    )

    with TaskGroup("supabase"):
        for table in sorted(WINDOW_TABLES):
            table_env = {**window_env, "TABLE": table}
            extract = BashOperator(
                task_id=f"extract_{table}",
                bash_command=EXTRACT,
                env=table_env,
                append_env=True,
            )
            load = BashOperator(
                task_id=f"load_{table}",
                bash_command=LOAD,
                env=table_env,
                append_env=True,
            )
            extract >> load >> build


cdebite_pipeline()
