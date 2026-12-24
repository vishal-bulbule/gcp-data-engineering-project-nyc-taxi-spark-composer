"""Local pre-check: the same rules as cab_demand_job.py, on one TLC month, without Spark.

Used before recording to know what numbers the Spark run must produce.
Needs: pip install pyarrow

Usage:
  python local_precheck.py yellow_tripdata_2025-01.parquet taxi_zone_lookup.csv 2025-01

Result for 2025-01 (run 2026-12-10): 3,475,226 read, 3,325,800 kept, 31,292 groups,
top slot Midtown Center / Wednesday / 18:00 with 3,304 trips.
"""

import sys
from datetime import datetime

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pcsv
import pyarrow.parquet as pq

DAYS = {1: "Sunday", 2: "Monday", 3: "Tuesday", 4: "Wednesday", 5: "Thursday", 6: "Friday", 7: "Saturday"}


def main(trip_file, zone_file, month):
    year, mon = map(int, month.split("-"))
    start = pa.scalar(datetime(year, mon, 1), pa.timestamp("us"))
    end = pa.scalar(datetime(year + (mon == 12), 1 if mon == 12 else mon + 1, 1), pa.timestamp("us"))

    t = pq.read_table(trip_file, columns=["tpep_pickup_datetime", "PULocationID", "trip_distance", "total_amount"])
    ts = t["tpep_pickup_datetime"]
    in_month = pc.and_(pc.greater_equal(ts, start), pc.less(ts, end))
    distance_ok = pc.fill_null(pc.greater(t["trip_distance"], 0), False)
    total_ok = pc.fill_null(pc.greater_equal(t["total_amount"], 0), False)
    zone_ok = pc.is_valid(t["PULocationID"])

    def count_true(mask):
        return pc.sum(mask.cast(pa.int64())).as_py() or 0

    n = t.num_rows
    print(f"rows read            {n:,}")
    print(f"outside {month}      {n - count_true(in_month):,}")
    print(f"distance 0 / missing {n - count_true(distance_ok):,}")
    print(f"negative total       {n - count_true(total_ok):,}")

    keep = pc.and_(pc.and_(in_month, distance_ok), pc.and_(total_ok, zone_ok))
    k = t.filter(keep)
    print(f"rows kept            {k.num_rows:,}")

    day_num = pc.day_of_week(k["tpep_pickup_datetime"], count_from_zero=False, week_start=7)  # Sunday = 1, like Spark
    hour = pc.hour(k["tpep_pickup_datetime"])
    groups = (
        pa.table({"zone_id": k["PULocationID"], "day_num": day_num, "hour": hour, "total": k["total_amount"]})
        .group_by(["zone_id", "day_num", "hour"])
        .aggregate([("total", "count")])
        .sort_by([("total_count", "descending")])
    )
    print(f"zone/day/hour groups {groups.num_rows:,}")

    zones = {r["LocationID"]: (r["Borough"], r["Zone"]) for r in pcsv.read_csv(zone_file).to_pylist()}
    print("top 10 slots:")
    for r in groups.slice(0, 10).to_pylist():
        borough, zone = zones.get(r["zone_id"], ("?", "?"))
        print(f"  {zone} ({borough})  {DAYS[r['day_num']]}  {r['hour']:02d}:00  {r['total_count']:,} trips")


if __name__ == "__main__":
    main(sys.argv[1], sys.argv[2], sys.argv[3])
