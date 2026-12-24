-- Volume and time per run. Cost per run comes from each batch's
-- "Approximate DCU usage" in the console (DCU-hours x $0.06, standard tier, us-central1).
SELECT
  finished_at,
  months_count,
  rows_read,
  rows_kept,
  rows_dropped,
  ROUND(100 * rows_dropped / rows_read, 2) AS pct_dropped,
  spark_seconds
FROM `tt-labs-02.cab_demand.pipeline_runs`
ORDER BY finished_at;
