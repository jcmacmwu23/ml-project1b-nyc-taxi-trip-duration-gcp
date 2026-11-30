"""Local Airflow orchestration for one replayable NYC taxi batch."""

from datetime import datetime, timedelta, timezone
import json
import os
import subprocess

from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.sdk import Param, dag, get_current_context, task


def invoke(step, metadata=None, *, inject_failure=False):
    args = [
        os.environ["TAXI_PIPELINE_PYTHON"], "-m", "taxi_gcp.batch", step,
        "--project", os.environ["TAXI_PROJECT"], "--region", os.environ.get("TAXI_REGION", "us-central1"),
        "--source", os.environ["TAXI_SOURCE"], "--date", os.environ["TAXI_SERVICE_DATE"],
        "--model-dir", os.environ["TAXI_MODEL_DIR"], "--model-version", os.environ["TAXI_MODEL_VERSION"],
        "--workdir", os.environ["TAXI_BATCH_WORKDIR"],
    ]
    if metadata is not None:
        args.extend(["--metadata", json.dumps(metadata)])
    if inject_failure:
        args.append("--fail-before-publish")
    env = dict(os.environ)
    if "TAXI_PIPELINE_PYTHONPATH" in env:
        env["PYTHONPATH"] = env["TAXI_PIPELINE_PYTHONPATH"]
    result = subprocess.run(args, env=env, stdout=subprocess.PIPE, text=True, check=True, timeout=240)
    output = json.loads(result.stdout)
    print(f"{step} completed for batch {output['batch_id']} in {output['invocation_seconds']} seconds")
    return output


@dag(
    dag_id="nyc_taxi_gcp_batch",
    start_date=datetime(2024, 4, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=3),
                  "execution_timeout": timedelta(minutes=5)},
    params={"fail_before_publish": Param(False, type="boolean")},
    tags=["gcp", "batch-ml"],
)
def taxi_batch():
    @task
    def validate_source():
        return invoke("prepare")

    @task(multiple_outputs=True)
    def upload_raw(plan):
        uploaded = invoke("upload", plan)
        project, dataset, table = uploaded["raw_table"].split(".")
        configuration = {"load": {
            "sourceUris": [uploaded["uri"]],
            "destinationTable": {"projectId": project, "datasetId": dataset, "tableId": table},
            "sourceFormat": "NEWLINE_DELIMITED_JSON",
            "writeDisposition": "WRITE_TRUNCATE",
            "maxBadRecords": 0,
            "schema": {"fields": [
                {"name": "row_key", "type": "STRING"},
                {"name": "pickup_local", "type": "STRING"},
                {"name": "pickup_zone", "type": "INTEGER"},
            ]},
        }}
        return {"metadata": uploaded, "configuration": configuration}

    @task
    def engineer_features(uploaded, load_job):
        return invoke("features", {**uploaded, "raw_job": load_job})

    @task
    def score_locally(features):
        return invoke("score", features)

    @task
    def publish_predictions(scored):
        context = get_current_context()
        inject = context["params"]["fail_before_publish"] and context["ti"].try_number == 1
        return invoke("publish", scored, inject_failure=inject)

    @task
    def validate_predictions(published):
        output = invoke("validate", published)
        print(json.dumps({key: output[key] for key in (
            "batch_id", "source", "accepted", "rejected", "scored", "published",
            "parity_rows", "predictions_sha256", "upload_state",
        )}, sort_keys=True))
        return output

    source = validate_source()
    uploaded = upload_raw(source)
    project = os.environ.get("TAXI_PROJECT", "")
    loaded = BigQueryInsertJobOperator(
        task_id="load_bigquery",
        configuration=uploaded["configuration"],
        project_id=project,
        location=os.environ.get("TAXI_REGION", "us-central1"),
        gcp_conn_id="google_cloud_default",
        impersonation_chain=f"taxi-batch-runtime@{project}.iam.gserviceaccount.com",
        force_rerun=True,
        result_timeout=120,
        deferrable=False,
    )
    features = engineer_features(uploaded["metadata"], loaded.output)
    validate_predictions(publish_predictions(score_locally(features)))


taxi_batch()
