"""cab_demand: where and when is cab demand highest?

Three tasks, read top to bottom:
  1. check_raw_files  - are the TLC files for these months in Cloud Storage?
  2. run_spark_job    - one serverless Spark batch turns them into demand per zone and hour
  3. check_results    - did BigQuery get a sensible answer?

Runs on the 15th of every month (TLC publishes about two months late).
Trigger it by hand with a "months" value to process any months you want.

Written for Managed Service for Apache Airflow (Cloud Composer 3) with Airflow 3.
On an Airflow 2 image, change the first import to:
    from airflow import DAG
    from airflow.decorators import task
    from airflow.models.param import Param
"""

import datetime as dt

import pendulum
from airflow.sdk import DAG, Param, task
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryCheckOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator

PROJECT_ID = "tt-labs-02"
REGION = "us-central1"
BUCKET = "tt-labs-02-cab-rides"
DATASET = "cab_demand"
SPARK_SA = f"cab-spark-sa@{PROJECT_ID}.iam.gserviceaccount.com"
JOB_FILE = f"gs://{BUCKET}/code/cab_demand_job.py"

with DAG(
    dag_id="cab_demand",
    schedule="0 6 15 * *",            # 06:00 UTC on the 15th of every month
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,                    # don't backfill months we never asked for
    max_active_runs=1,                # two runs at once would overwrite the same table
    default_args={"retries": 1, "retry_delay": dt.timedelta(minutes=3)},
    params={
        "months": Param(
            "",
            type="string",
            description="Comma list like 2025-01,2025-02. Empty = the month two months ago.",
        )
    },
    tags=["cab-rides", "project-3"],
) as dag:

    @task
    def check_raw_files(params=None):
        """Decide which months to process and fail early if a file is missing."""
        months = ((params or {}).get("months") or "").replace(" ", "")
        if not months:
            months = pendulum.now("UTC").subtract(months=2).format("YYYY-MM")
        month_list = months.split(",")
        for m in month_list:
            dt.datetime.strptime(m, "%Y-%m")  # stops on a typo like 2025-1 or 2025/01

        gcs = GCSHook()
        missing = [
            m for m in month_list
            if not gcs.exists(BUCKET, f"raw/yellow/yellow_tripdata_{m}.parquet")
        ]
        if missing:
            raise ValueError(f"Not in gs://{BUCKET}/raw/yellow/ yet: {missing}")

        stamp = pendulum.now("UTC").format("YYYYMMDD-HHmmss")
        return {
            "months": ",".join(month_list),
            "batch_id": f"cab-{stamp}-{len(month_list):02d}m",  # lowercase, 4-63 chars
        }

    plan = check_raw_files()

    run_spark_job = DataprocCreateBatchOperator(
        task_id="run_spark_job",
        project_id=PROJECT_ID,
        region=REGION,
        # One new batch per attempt. With a fixed id, a retry or a Clear finds the old
        # FAILED batch ("Batch with given id already exists"), attaches to it and fails again.
        batch_id="{{ ti.xcom_pull(task_ids='check_raw_files')['batch_id'] }}-t{{ ti.try_number }}",
        batch={
            "pyspark_batch": {
                "main_python_file_uri": JOB_FILE,
                "args": [
                    "--bucket", BUCKET,
                    "--months", "{{ ti.xcom_pull(task_ids='check_raw_files')['months'] }}",
                    "--dataset", DATASET,
                    "--run-id", "{{ run_id }}",
                ],
            },
            "runtime_config": {
                "version": "4.0",
                "properties": {
                    "dataproc.tier": "standard",                    # 4.0 defaults to premium
                    "spark.dynamicAllocation.maxExecutors": "8",    # cost guard
                },
            },
            "environment_config": {
                "execution_config": {
                    "service_account": SPARK_SA,
                    # Runtime 4.0 needs a subnetwork. The console fills this in for you;
                    # the API doesn't. (This is the line we add in the fix.)
                    "subnetwork_uri": "default",
                    "ttl": {"seconds": 2700},  # 45 min hard stop; the 4.0 default is 1 h
                },
            },
        },
    )

    check_results = BigQueryCheckOperator(
        task_id="check_results",
        use_legacy_sql=False,
        location=REGION,
        sql=f"""
            SELECT
              (SELECT COUNT(*) FROM `{PROJECT_ID}.{DATASET}.demand_by_zone_hour`
                 WHERE run_id = '{{{{ run_id }}}}') > 0
              AND
              (SELECT LOGICAL_AND(rows_kept >= 0.9 * rows_read AND rows_read > 0)
                 FROM `{PROJECT_ID}.{DATASET}.pipeline_runs`
                 WHERE run_id = '{{{{ run_id }}}}')
        """,
    )

    plan >> run_spark_job >> check_results
