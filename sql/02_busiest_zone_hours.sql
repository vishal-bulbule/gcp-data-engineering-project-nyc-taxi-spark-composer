-- The business question: where and when is demand highest?
-- Top 10 pickup zone + day + hour slots across every month in the table.
SELECT
  zone,
  borough,
  day_of_week,
  pickup_hour,
  SUM(trips) AS trips,
  ROUND(SUM(trips * avg_total_usd) / SUM(trips), 2) AS avg_total_usd
FROM `tt-labs-02.cab_demand.demand_by_zone_hour`
GROUP BY zone, borough, day_of_week, pickup_hour
ORDER BY trips DESC
LIMIT 10;
