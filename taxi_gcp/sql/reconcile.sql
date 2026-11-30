WITH raw AS (
  SELECT COUNT(*) AS source, COUNT(DISTINCT row_key) AS unique_source
  FROM `{raw_table}`
),
features AS (
  SELECT COUNT(*) AS accepted, COUNT(DISTINCT row_key) AS unique_features
  FROM `{feature_table}`
),
predictions AS (
  SELECT COUNT(*) AS published, COUNT(DISTINCT row_key) AS unique_predictions,
    COUNTIF(row_key IS NULL OR prediction_minutes IS NULL OR
            IS_NAN(prediction_minutes) OR IS_INF(prediction_minutes) OR prediction_minutes <= 0
            OR batch_id IS DISTINCT FROM @batch_id
            OR model_version IS DISTINCT FROM @model_version
            OR model_sha256 IS DISTINCT FROM @model_sha256
            OR service_date IS DISTINCT FROM @service_date) AS invalid_predictions
  FROM `{prediction_table}`
),
missing_source AS (
  SELECT COUNT(*) AS features_without_source
  FROM `{feature_table}` AS feature
  LEFT JOIN `{raw_table}` AS raw_row USING (row_key)
  WHERE raw_row.row_key IS NULL
),
differences AS (
  SELECT COUNTIF(feature.row_key IS NULL OR prediction.row_key IS NULL) AS key_mismatches
  FROM `{feature_table}` AS feature
  FULL OUTER JOIN `{prediction_table}` AS prediction USING (row_key)
)
SELECT *, source - accepted AS rejected
FROM raw CROSS JOIN features CROSS JOIN predictions CROSS JOIN missing_source CROSS JOIN differences
