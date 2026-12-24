"""Cab Rides: where and when is demand highest?

A PySpark job for Managed Service for Apache Spark (serverless batch, runtime 4.0).

It reads NYC TLC yellow-taxi trip files (Parquet) from Cloud Storage, keeps the
trips that make sense, counts trips per pickup zone, day of week and hour, and
writes the answer to BigQuery. It also appends one row per run to a small
pipeline_runs table, so we can compare volume and run time between runs.

Arguments:
  --bucket    data bucket: raw/yellow/*.parquet, raw/zones/taxi_zone_lookup.csv,
              and the temporary files of the BigQuery write
  --months    comma list of months, for example 2025-01 or 2025-01,2025-02
  --dataset   BigQuery dataset, for example cab_demand
  --run-id    who started this run (the Airflow run id, or "manual")

Data source: NYC Taxi & Limousine Commission (TLC) Trip Record Data, public.
"""

import argparse
import time
from datetime import datetime, timezone

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--months", required=True)
    parser.add_argument("--dataset", required=True)
    parser.add_argument("--run-id", default="manual")
    return parser.parse_args()


def main():
    args = parse_args()
    started = time.time()
    months = [m.strip() for m in args.months.split(",") if m.strip()]

    spark = SparkSession.builder.appName("cab-demand").getOrCreate()
    # TLC timestamps are New York wall-clock times with no time zone.
    # Keeping the session in UTC means Spark never shifts them.
    spark.conf.set("spark.sql.session.timeZone", "UTC")

    # 1. Read only the months we were asked for, and only the columns we need.
    #    Selecting columns by name keeps the job safe when TLC adds a column
    #    (cbd_congestion_fee in 2025, request_source in mid-2026).
    paths = [f"gs://{args.bucket}/raw/yellow/yellow_tripdata_{m}.parquet" for m in months]
    trips = spark.read.parquet(*paths).select(
        F.col("tpep_pickup_datetime").alias("pickup_ts"),
        F.col("PULocationID").cast("int").alias("zone_id"),
        F.col("trip_distance").cast("double").alias("distance_mi"),
        F.col("total_amount").cast("double").alias("total_usd"),
    )
    rows_read = trips.count()

    # 2. Keep trips that make sense for a demand question.
    #    - pickup inside the months we asked for (each file has a few stray dates)
    #    - a real distance, and a total that isn't negative (refunds, voids)
    clean = trips.where(
        F.date_format("pickup_ts", "yyyy-MM").isin(months)
        & (F.col("distance_mi") > 0)
        & (F.col("total_usd") >= 0)
        & F.col("zone_id").isNotNull()
    )

    # 3. Zone names: 265 rows, small enough to send to every executor.
    zones = spark.read.csv(
        f"gs://{args.bucket}/raw/zones/taxi_zone_lookup.csv",
        header=True,
        schema="zone_id INT, borough STRING, zone STRING, service_zone STRING",
    )

    # 4. The answer: trips per month, pickup zone, day of week and hour.
    demand = (
        clean.withColumn("pickup_month", F.date_format("pickup_ts", "yyyy-MM"))
        .withColumn("day_num", F.dayofweek("pickup_ts"))          # 1 = Sunday ... 7 = Saturday
        .withColumn("day_of_week", F.date_format("pickup_ts", "EEEE"))
        .withColumn("pickup_hour", F.hour("pickup_ts"))
        .groupBy("pickup_month", "zone_id", "day_num", "day_of_week", "pickup_hour")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("total_usd"), 2).alias("avg_total_usd"),
            F.round(F.avg("distance_mi"), 2).alias("avg_distance_mi"),
        )
        .join(F.broadcast(zones), "zone_id", "left")
        .withColumn("run_id", F.lit(args.run_id))
        .cache()
    )
    rows_kept = demand.agg(F.sum("trips")).first()[0] or 0

    # 5. Write the answer. Overwrite = every run rebuilds the table for the months
    #    it was given, so running the same months twice gives the same table.
    (
        demand.write.format("bigquery")
        .option("table", f"{args.dataset}.demand_by_zone_hour")
        .option("writeMethod", "indirect")
        .option("temporaryGcsBucket", args.bucket)
        .mode("overwrite")
        .save()
    )

    # 6. One row about this run: volume in, volume kept, seconds inside Spark.
    run_schema = T.StructType([
        T.StructField("run_id", T.StringType()),
        T.StructField("months", T.StringType()),
        T.StructField("months_count", T.IntegerType()),
        T.StructField("rows_read", T.LongType()),
        T.StructField("rows_kept", T.LongType()),
        T.StructField("rows_dropped", T.LongType()),
        T.StructField("spark_seconds", T.DoubleType()),
        T.StructField("finished_at", T.TimestampType()),
    ])
    run_row = spark.createDataFrame(
        [(
            args.run_id,
            ",".join(months),
            len(months),
            int(rows_read),
            int(rows_kept),
            int(rows_read - rows_kept),
            round(time.time() - started, 1),
            datetime.now(timezone.utc),
        )],
        run_schema,
    )
    (
        run_row.write.format("bigquery")
        .option("table", f"{args.dataset}.pipeline_runs")
        .option("writeMethod", "indirect")
        .option("temporaryGcsBucket", args.bucket)
        .mode("append")
        .save()
    )

    print(
        f"CAB-DEMAND DONE months={len(months)} rows_read={rows_read} "
        f"rows_kept={rows_kept} dropped={rows_read - rows_kept} "
        f"seconds={round(time.time() - started, 1)}"
    )
    spark.stop()


if __name__ == "__main__":
    main()
