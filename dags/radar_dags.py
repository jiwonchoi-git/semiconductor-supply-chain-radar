"""Airflow DAGs for the supply-chain radar.

gdelt_backfill_eval  (manual trigger)
    Backfill the GDELT files around each replayed earthquake, one retryable task per window,
    then verify the files exist, then run the evaluation chain. Every step is idempotent:
    gdelt_poller.py skips files already in the bucket, the loaders upsert on a key.
    The last task (load_alerts.py) exits non-zero if MongoDB and Spark SQL counts differ,
    so a disagreement fails the DAG run (a data-quality gate).

quiet_day_check  (daily)
    Re-measures false alarms over all quiet files and refreshes the EDA.

Set the Airflow Variables `radar_dir` (the project folder holding gdelt_poller.py) and
`radar_python` (path of a Python that has the project's packages installed).
MONGODB_URI and Google ADC credentials must be in the environment of the Airflow worker.
"""
import datetime as dt

try:  # Airflow 3
    from airflow.providers.standard.operators.bash import BashOperator
except ImportError:  # Airflow 2
    from airflow.operators.bash import BashOperator
from airflow import DAG

DEFAULT_ARGS = {
    "owner": "jiwon",
    "retries": 3,                           # retryable
    "retry_delay": dt.timedelta(minutes=2),
    "retry_exponential_backoff": True,
}

# (event id, window start, window end), UTC YYYYMMDDHHMMSS, 15-minute files
EVENT_WINDOWS = [
    ("E1", "20240402230000", "20240403060000"),
    ("E6", "20250120150000", "20250120220000"),
    ("E8", "20251227140000", "20251227210000"),
]


def sh(cmd):
    # Variables are read at run time (templated), not on every DAG-file parse:
    #   radar_dir    project folder holding the scripts
    #   radar_python python that has pyspark, pymongo, google-cloud-storage installed
    cmd = cmd.replace("python3 ", "{{ var.value.get('radar_python', 'python3') }} ", 1)
    return 'cd "{{ var.value.get(\'radar_dir\', \'.\') }}" && ' + cmd


with DAG(
    dag_id="gdelt_backfill_eval",
    description="Backfill GDELT around replayed quakes, then evaluate and cross-check",
    default_args=DEFAULT_ARGS,
    schedule=None,
    start_date=dt.datetime(2026, 12, 1),
    catchup=False,
    max_active_tasks=3,
    tags=["radar", "backfill"],
) as backfill_dag:
    backfills = [
        BashOperator(
            task_id=f"backfill_{eid}",
            bash_command=sh(f"python3 gdelt_poller.py --backfill {start} {end}"),
        )
        for eid, start, end in EVENT_WINDOWS
    ]
    detect = BashOperator(task_id="event_detection", bash_command=sh("python3 event_detection.py"))
    tiers = BashOperator(task_id="tier_replay", bash_command=sh("python3 tier_replay.py"))
    load = BashOperator(task_id="load_alerts_and_count_twice", bash_command=sh("python3 load_alerts.py"))

    backfills >> detect
    backfills >> tiers
    tiers >> load

with DAG(
    dag_id="quiet_day_check",
    description="Daily false-alarm measurement and EDA refresh",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=dt.datetime(2026, 12, 1),
    catchup=False,
    tags=["radar", "monitoring"],
) as daily_dag:
    quiet = BashOperator(task_id="quiet_check", bash_command=sh("python3 quiet_check.py"))
    eda = BashOperator(task_id="eda", bash_command=sh("python3 eda_gkg.py --every 4"))
    quiet >> eda
