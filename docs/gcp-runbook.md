# Run the NYC Taxi GCP batch

The pipeline uses a small deterministic sample of April 1, 2024 TLC Yellow Taxi pickups and the existing approved MLflow version 1. The input contains the original pickup time and zone plus the source row key. It projects out the outcome and other fields before upload. The sample and its local parity reference are generated together.

Provision the lab using the [Terraform runbook](../infra/gcp/README.md). The default location is `us-central1`. Use CPython 3.13 for the scorer.

## Prepare the model and input

For a fresh clone, follow [Start here from a fresh clone](../README.md#start-here-from-a-fresh-clone) to create `.local/demo`. Set `TAXI_LOCAL_ROOT` to that directory or to another completed TLC replay. The directory must contain the cached TLC Parquet, the normalized snapshot, the MLflow files, and the local April 1 prediction partition. Use artifacts you trust because the model uses Python serialization.

~~~bash
python3.13 -m venv .local/gcp-python
.local/gcp-python/bin/python -m pip install -c constraints.txt -e '.[test]' -r requirements-gcp.txt
export TAXI_PIPELINE_PYTHON="$PWD/.local/gcp-python/bin/python"

export TAXI_PROJECT="$(gcloud config get-value project)"
export TAXI_REGION=us-central1
export TAXI_SERVICE_DATE=2024-04-01
export TAXI_MODEL_VERSION=1
export TAXI_SOURCE="$PWD/.local/gcp/april-01.jsonl"
export TAXI_BATCH_WORKDIR="$PWD/.local/gcp/batches"
export MLFLOW_ENABLE_TELEMETRY=false
export GOOGLE_APPLICATION_CREDENTIALS="${CLOUDSDK_CONFIG:-$HOME/.config/gcloud}/application_default_credentials.json"

MODEL_ID=$(sqlite3 -readonly "$TAXI_LOCAL_ROOT/mlflow.db" \
  "SELECT replace(source,'models:/','') FROM model_versions WHERE name='yellow-taxi-duration' AND version=1;")
export TAXI_MODEL_DIR="$TAXI_LOCAL_ROOT/mlartifacts/models/$MODEL_ID/artifacts"
SNAP=$("$TAXI_PIPELINE_PYTHON" -c 'import json,sys; print(json.load(open(sys.argv[1]))["snapshot"]["snapshot"])' \
  "$TAXI_LOCAL_ROOT/reports/replay.json")

"$TAXI_PIPELINE_PYTHON" -m taxi_gcp.sample \
  --root "$TAXI_LOCAL_ROOT" --snapshot "$SNAP" \
  --date "$TAXI_SERVICE_DATE" --limit 1000 --output "$TAXI_SOURCE"
~~~

The sample builder checks the raw file and source snapshot hashes, then joins the selected pickup keys to the original Parquet row ordinals and the existing local predictions. It records the original source URL, SHA-256, snapshot, model version, and reference rows next to the JSONL. The runner checks that reference when present.

## Run directly

~~~bash
"$TAXI_PIPELINE_PYTHON" -m taxi_gcp.batch run \
  --project "$TAXI_PROJECT" --region "$TAXI_REGION" --source "$TAXI_SOURCE" \
  --date "$TAXI_SERVICE_DATE" --model-dir "$TAXI_MODEL_DIR" \
  --model-version "$TAXI_MODEL_VERSION" --workdir "$TAXI_BATCH_WORKDIR"
~~~

The batch ID hashes the projected source, date, version, model artifacts, and scoring code. Upload uses a create-only Cloud Storage generation precondition. Repeat uploads read the existing generation and check its checksum. The BigQuery raw, feature, prediction, and summary tables are scoped to the batch ID. Loads and feature queries use atomic `WRITE_TRUNCATE`, so retries can submit fresh jobs without appending duplicate rows. A retry after an ambiguous network response may submit a second job. The resulting batch tables still reconcile by key.

The source and output schemas are explicit. Feature SQL rejects invalid zone values, dates, and ambiguous New York times. The local scorer reuses the original model predictor and enforces one finite positive value per row. Reconciliation checks unique keys, source coverage, accepted/rejected/published counts, model identity, and the published schema. A successful run writes a BigQuery summary row and a local `summary.json` with job IDs and hashes. Use the summary as the success marker when consuming batch tables. Publication and the final quality check are separate operations.

## Run Airflow and exercise recovery

Airflow uses a separate virtual environment to keep its provider constraints independent of model serialization dependencies.

~~~bash
python3.13 -m venv .local/airflow-venv
.local/airflow-venv/bin/pip install 'apache-airflow[google]==3.4.0' \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.4.0/constraints-3.13.txt

export AIRFLOW_HOME="$PWD/.local/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/airflow/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW_CONN_GOOGLE_CLOUD_DEFAULT="{\"conn_type\":\"google_cloud_platform\",\"extra\":{\"project\":\"$TAXI_PROJECT\"}}"

.local/airflow-venv/bin/airflow db migrate
.local/airflow-venv/bin/airflow dags test nyc_taxi_gcp_batch \
  --dagfile-path "$AIRFLOW__CORE__DAGS_FOLDER/nyc_taxi_gcp.py" \
  --conf '{"fail_before_publish":true}'
.local/airflow-venv/bin/airflow dags test nyc_taxi_gcp_batch \
  --dagfile-path "$AIRFLOW__CORE__DAGS_FOLDER/nyc_taxi_gcp.py"
~~~

The DAG uses the Google provider's `BigQueryInsertJobOperator` to load from Cloud Storage and Python tasks for validation, upload, features, local scoring, publication, and final checks. The connection gets ADC from the local process and the provider impersonates the Terraform-created account. Python uses the same impersonation pattern. XCom carries table names, IDs, checksums, and counts. Taxi rows stay in Cloud Storage, BigQuery, or the local scoring workspace.

The DAG is manual with catchup disabled and one active run at a time. The lab's source service date is explicit and independent of Airflow's logical date and data interval. For a real daily schedule, choose the New York timezone, map each data interval to one source and service date, and use the existing batch identity contract for backfills. The task timeout is five minutes and tasks receive one retry after three seconds. Failure injection stops the first publication attempt before writing to BigQuery. The retry picks up the existing local predictions and leaves the upstream tasks intact. In a scheduler-driven deployment, clear the failed task and downstream checks after fixing a terminal error. Keep the pinned input and model available.

Use the Airflow task log to identify the failed operation, then find its cloud job through the execution summary. Use BigQuery Job History for scanned bytes and job errors. Cloud Logging also records BigQuery audit events from the runtime service account.

~~~bash
gcloud logging read 'protoPayload.serviceName="bigquery.googleapis.com"' \
  --project="$TAXI_PROJECT" --freshness=1h --limit=10 \
  --format='table(timestamp,protoPayload.methodName)'
"$TAXI_PIPELINE_PYTHON" -m pytest -q tests/test_gcp_batch.py
TAXI_RUN_GCP_TESTS=1 "$TAXI_PIPELINE_PYTHON" -m pytest -q tests/test_gcp_features.py
~~~

## Cost and cleanup

Queries set a 100 MiB maximum billed per job. BigQuery on-demand compute charges depend on bytes billed after the monthly allowance, and the small tables incur storage based on retained data. Cloud Storage charges for retained bytes, operations, and applicable transfer. Both services are colocated. Each of the bucket objects and default BigQuery tables has a 14-day lifecycle or expiration. The verification lab used a $5 budget with 50%, 90%, and 100% alerts on usage before credits. These are notifications. See [BigQuery pricing](https://cloud.google.com/bigquery/pricing) and [Cloud Storage pricing](https://cloud.google.com/storage/pricing).

Follow the [Terraform teardown instructions](../infra/gcp/README.md#teardown) when finished. Save the batch summary and Airflow recovery evidence first.
