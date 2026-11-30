"""Opt-in BigQuery integration test for New York pickup semantics."""

from datetime import date
import os
from pathlib import Path

import pytest

pytest.importorskip("google.cloud.bigquery")

from taxi_gcp.batch import Batch, SQL

pytestmark = pytest.mark.skipif(
    os.getenv("TAXI_RUN_GCP_TESTS") != "1", reason="Requires the provisioned GCP lab and ADC",
)


@pytest.mark.parametrize(("day", "invalid_hour", "valid_hour"), [
    ("2024-03-10", 2, 3),
    ("2024-11-03", 1, 2),
])
def test_bigquery_excludes_dst_gaps_and_folds(day, invalid_hour, valid_hour):
    batch = Batch(os.environ["TAXI_PROJECT"], os.getenv("TAXI_REGION", "us-central1"),
                  Path("."), day, Path("."), 1, Path("."))
    _, bq = batch.clients()
    fixture = f"""
      UNNEST([
        STRUCT('ambiguous' AS row_key, '{day}T{invalid_hour:02}:30:00' AS pickup_local, 161 AS pickup_zone),
        STRUCT('valid' AS row_key, '{day}T{valid_hour:02}:30:00' AS pickup_local, 161 AS pickup_zone),
        STRUCT('zone_out_of_range' AS row_key, '{day}T{valid_hour:02}:30:00' AS pickup_local, 266 AS pickup_zone),
        STRUCT('malformed' AS row_key, 'not-a-timestamp' AS pickup_local, 161 AS pickup_zone),
        STRUCT('no_pickup_time' AS row_key, CAST(NULL AS STRING) AS pickup_local, 161 AS pickup_zone)
      ])
    """
    sql = (SQL / "features.sql").read_text().replace("`{raw_table}`", fixture)
    job = bq.query(sql, job_config=batch.query_config({}, include_lineage=False))
    assert [(row.row_key, row.pickup_hour, row.pickup_weekday, row.service_date)
            for row in job.result(timeout=45)] == [("valid", valid_hour, 6, date.fromisoformat(day))]
