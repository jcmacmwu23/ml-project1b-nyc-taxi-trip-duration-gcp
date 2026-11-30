WITH local_times AS (
  SELECT *, SAFE_CAST(pickup_local AS DATETIME) AS local_time
  FROM `{raw_table}`
),
utc_times AS (
  SELECT *, TIMESTAMP(local_time, 'America/New_York') AS pickup_at
  FROM local_times
)
SELECT row_key, pickup_at, DATE(local_time) AS service_date, pickup_zone,
  EXTRACT(HOUR FROM local_time) AS pickup_hour,
  MOD(EXTRACT(DAYOFWEEK FROM local_time) + 5, 7) AS pickup_weekday
FROM utc_times
WHERE pickup_zone BETWEEN 1 AND 265
  AND DATE(local_time) = @service_date
  AND DATETIME(pickup_at, 'America/New_York') = local_time
  AND DATETIME(TIMESTAMP_SUB(pickup_at, INTERVAL 1 HOUR), 'America/New_York') != local_time
  AND DATETIME(TIMESTAMP_ADD(pickup_at, INTERVAL 1 HOUR), 'America/New_York') != local_time
