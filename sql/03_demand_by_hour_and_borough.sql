-- When: trips per hour of day, per borough (chart this in the results pane).
SELECT
  pickup_hour,
  borough,
  SUM(trips) AS trips
FROM `tt-labs-02.cab_demand.demand_by_zone_hour`
WHERE borough NOT IN ('Unknown', 'N/A')
GROUP BY pickup_hour, borough
ORDER BY pickup_hour, trips DESC;

-- Where: top 5 pickup zones overall.
SELECT
  zone,
  borough,
  SUM(trips) AS trips
FROM `tt-labs-02.cab_demand.demand_by_zone_hour`
GROUP BY zone, borough
ORDER BY trips DESC
LIMIT 5;
