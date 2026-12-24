# GCP Data Engineering Project: NYC Taxi Demand with Serverless Spark, BigQuery and Cloud Composer (Airflow 3)

An end to end data engineering project on Google Cloud. A PySpark job on **Managed Service for Apache Spark** (serverless batches, formerly Dataproc Serverless) reads NYC yellow-taxi trip files from Cloud Storage, answers one business question, and writes the result to **BigQuery**. An **Apache Airflow 3 DAG on Cloud Composer 3** runs it every month, checks the answer, and records one row per run so you can compare volume, time and cost between runs.

## Video walkthrough

The build, the real failure and its fix, cost per run, and cleanup:

<div align="center">
<a href="https://www.youtube.com/watch?v=w9gzaMSX89k"><img src="assets/video-thumbnail.jpg" width="560" alt="End-to-End Google Cloud Data Engineering Project | Process &amp; Analyze 48 Million Taxi Trips"/></a><br/>
<b><a href="https://www.youtube.com/watch?v=w9gzaMSX89k">End-to-End Google Cloud Data Engineering Project | Process &amp; Analyze 48 Million Taxi Trips</a></b><br/>
<sub>TechTrapture on YouTube</sub>
</div>

**The question this project answers:** where and when is cab demand highest in New York?

Keywords: gcp data engineering project, end to end data engineering project, pyspark project on google cloud, serverless spark, dataproc serverless, managed service for apache spark, bigquery, cloud composer, airflow 3, nyc taxi data pipeline, data engineering project for beginners.

## Architecture

```
NYC TLC yellow-taxi files (Parquet)
        |  upload_months.sh (curl streamed into Cloud Storage)
        v
Cloud Storage  gs://<bucket>/raw/yellow/*.parquet  +  raw/zones/taxi_zone_lookup.csv
        |
        |  Cloud Composer 3 (Airflow 3) DAG "cab_demand", 06:00 UTC on the 15th of each month
        |    1. check_raw_files   month list valid, files present, else fail early
        |    2. run_spark_job     one serverless Spark batch (runtime 4.0, standard tier)
        |    3. check_results     BigQuery check: rows written, at least 90% of rows kept
        v
BigQuery dataset cab_demand
        demand_by_zone_hour   trips by month, pickup zone, day of week and hour
        pipeline_runs         one row per run: rows read, kept, dropped, seconds
```

## What is in this repo

| File | What it does |
|---|---|
| [cab_demand_job.py](cab_demand_job.py) | The PySpark job: read months, clean, count trips per zone/day/hour, broadcast-join zone names, write to BigQuery, append a run row. |
| [cab_demand_dag.py](cab_demand_dag.py) | The Airflow 3 DAG: check files, submit the Spark batch as its own service account, check the result. |
| [local_precheck.py](local_precheck.py) | The same cleaning rules on one month with PyArrow, no Spark. Use it to know what numbers the Spark run must produce. |
| [upload_months.sh](upload_months.sh) | Streams TLC months straight into your bucket without saving them on your machine. |
| [sql/01_grants.sql](sql/01_grants.sql) | Dataset-level BigQuery access for the Spark and Airflow service accounts. |
| [sql/02_busiest_zone_hours.sql](sql/02_busiest_zone_hours.sql) | The business answer: top 10 pickup zone, day and hour slots. |
| [sql/03_demand_by_hour_and_borough.sql](sql/03_demand_by_hour_and_borough.sql) | Trips per hour per borough, and the top 5 zones. |
| [sql/04_runs_compare.sql](sql/04_runs_compare.sql) | Volume and time per run, to compare 1, 3 and 12 months. |

## How the job cleans the data

- Reads only the months you ask for and only four columns, selected by name, so new TLC columns do not break it.
- Keeps trips whose pickup falls inside the requested months, with distance above 0 and a total that is not negative.
- Treats TLC timestamps as New York wall-clock times (Spark session time zone set to UTC so nothing is shifted).
- Joins the 265-row zone lookup with a broadcast join.
- Writes with overwrite, so running the same months twice gives the same table.

`local_precheck.py` on January 2025 gave 3,475,226 rows read, 3,325,800 kept and 31,292 zone/day/hour groups, with Midtown Center on Wednesday at 18:00 as the top slot (3,304 trips).

## Setup

1. A Google Cloud project with billing. Replace the constants at the top of `cab_demand_dag.py` (`PROJECT_ID`, `REGION`, `BUCKET`, `DATASET`, `SPARK_SA`) and the project and service account names in `sql/*.sql` with yours.
2. Two service accounts: one for the Spark batch (BigQuery data editor on the dataset, access to the bucket, and the Dataproc worker role; the video shows the exact roles) and the one your Composer environment runs as (it needs Service Account User on the Spark service account to submit batches as it).
3. A Cloud Storage bucket, with `raw/zones/taxi_zone_lookup.csv` and the months you want:

   ```bash
   bash upload_months.sh 2025 1 3     # year, first month, last month
   ```

4. A BigQuery dataset named `cab_demand`, then run `sql/01_grants.sql` in the BigQuery editor.
5. Copy `cab_demand_job.py` to `gs://<bucket>/code/` and the DAG to your Composer environment's DAGs folder.
6. Trigger the DAG by hand with a `months` value such as `2025-01,2025-02`, or leave it empty to process the month two months ago (TLC publishes about two months late).
7. Run the queries in `sql/` to see the answer and compare runs.

## Things worth knowing

- Airflow 3 import: the DAG uses `from airflow.sdk import DAG, Param, task`. On an Airflow 2 image use the imports shown in the DAG's docstring.
- Spark runtime 4.0 needs a subnetwork; the console fills it in, the API does not (`subnetwork_uri` in the DAG).
- Each task attempt creates its own batch id. A fixed id makes a retry attach to the old failed batch and fail again.
- `max_active_runs=1` because two runs at once would overwrite the same table.
- The batch has a 45 minute hard stop and at most 8 executors as a cost guard.

## Cost and cleanup

The Spark runs are cents each. The Composer environment bills every hour it exists, so it is the real cost of this project: delete the environment, the bucket contents and the BigQuery dataset when you are done. The video shows the measured cost per run and the cleanup.

## Data and credit

Trip data: NYC Taxi and Limousine Commission (TLC) Trip Record Data, https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page. TLC makes no representations as to the accuracy of these data. This project is not affiliated with or endorsed by the NYC TLC.

## About

Built by Vishal Bulbule, Google Developer Expert, for [TechTrapture](https://www.techtrapture.com): production-grade data engineering on Google Cloud. More projects and the course: https://academy.techtrapture.com/
