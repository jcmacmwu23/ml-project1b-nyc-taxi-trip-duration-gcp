# NYC taxi duration and batch MLOps

Predict yellow taxi trip duration from pickup zone, hour, and weekday. The local CPU workflow compares a historical median with a scikit-learn boosted tree, releases approved MLflow versions, and publishes Parquet predictions by service date.

~~~mermaid
flowchart LR
    TLC["NYC TLC Jan–Apr 2024 Parquet"] --> D["DuckDB ingestion and source manifest"]
    D --> P["Pickup features"]
    D --> L["Trip outcomes and availability"]
    P --> E["Chronological fit and evaluation"]
    L -->|"Visible by cutoff"| E
    E --> R["MLflow and SQLite"]
    R --> G["Validation gate and release"]
    G --> A["Approved model alias"]
    A -->|"Resolve and persist once"| B["Daily batch plan"]
    P --> B
    B --> C["Immutable Parquet and manifest"]
    C --> I["Atomic active partition pointer"]
    I --> M["Input shift and delayed error"]
    L -->|"Join as of replay clock"| M
    G -->|"Restore version and replay a day"| B
~~~

## Clean setup and replay

Use native CPython 3.13 on macOS or Linux. Allow a few GB for dependencies, raw files, snapshots, and results. The first setup fetches public data and installs dependencies.

~~~sh
python3.13 -m venv .venv
source .venv/bin/activate
python -m pip install -c constraints.txt -e '.[test]'
export MLFLOW_ENABLE_TELEMETRY=false
python -m pytest -q
python scripts/replay.py --root .local/demo
~~~

Use a fresh registry directory for each rehearsal. The report is written to `.local/demo/reports/replay.json`. For offline verification, copy or link the original `raw/` directory into a new root and pass `--offline`. For a deterministic promotion and rollback rehearsal, run `python scripts/replay.py --root .local/rollback-demo --fixture`. All compute and artifacts stay local. Databricks Lakeflow and Unity Catalog remain stretch work.

## Data and release contracts

- Training uses January pickups and outcomes visible by February 3. Validation uses February pickups and outcomes visible by March 3. March 4–31 is held out with an April 3 label cutoff. April 1–7 is the daily scoring replay.
- Simulated outcomes arrive 24 hours after drop-off. Public TLC files typically arrive around two months after the reporting month. Outcomes outside 1–120 minutes are excluded from evaluation. All valid pickups are scored regardless of the eventual outcome. DST gaps or folds are excluded where the source offset cannot be established.
- The median groups by pickup zone, hour, and weekday/weekend. Groups with fewer than 30 examples fall back to the global median. Both models train on up to 250,000 deterministically selected January rows.
- February MAE must improve by at least 5% over the median and match or beat the incumbent. Weekday, weekend, peak, and off-peak slices with at least 1,000 rows may regress by at most 10% against the incumbent. Peak hours are 07–09 and 16–18 inclusive. Evaluation predictions must be finite and positive.
- Ingestion records source and normalized file hashes and pickup rejection counts. Batch input counts start at the validated pickup snapshot. Use the ingestion manifest for upstream rejections.
- Keep the registry and artifacts together. The artifacts contain serialized scikit-learn models. Load only artifacts from your own trusted replay directory.

[Architecture diagram](docs/architecture.png) · [Operator runbook](docs/runbook.md) · [Five-minute demo](docs/demo.md) · [Measured results](docs/results.md) · [NYC TLC trip records](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)

Run manifests include a SHA-256 fingerprint of the scorer source and record the Git commit when available.

## Google Cloud extension

The GCP lab reuses the local MLflow model and the pickup feature contract.

~~~mermaid
flowchart LR
    subgraph Local
        TLC["TLC Parquet sample"] --> A["Validate pickup input"]
        M["Pinned MLflow v1"] --> I["Python scoring"]
        Airflow["Local Airflow"] -. orchestrates .-> A
        Airflow -. orchestrates .-> I
    end
    subgraph GCP["GCP · us-central1"]
        R["Cloud Storage raw JSONL"] --> B["BigQuery staging"]
        B --> F["BigQuery pickup features"]
        P["BigQuery predictions"] --> Q["Reconcile keys and counts"]
        Q --> S["BigQuery execution summary"]
    end
    A --> R
    F --> I
    I --> P
~~~

The 1,000-trip April 1 replay and Airflow recovery ran against the provisioned lab. See the [GCP runbook](docs/gcp-runbook.md) for setup and execution, the [Terraform runbook](infra/gcp/README.md) for provisioning and teardown, and the [AWS, Azure, and GCP comparison](docs/gcp-cloud-comparison.md) for design tradeoffs and production extensions.

### Start here from a fresh clone

1. Install CPython 3.13 dependencies as shown in [Clean setup and replay](#clean-setup-and-replay). From the repository root, run the local TLC replay to build the model and reference data for the cloud batch.

   ~~~bash
   python scripts/replay.py --root .local/demo
   export TAXI_LOCAL_ROOT="$PWD/.local/demo"
   ~~~

   The replay downloads public TLC data and creates a normalized snapshot, an MLflow registry and model artifact, and April 1 reference predictions. If you have a completed TLC replay already, set `TAXI_LOCAL_ROOT` to that directory and reuse its artifacts.
2. Select your own billing-enabled Google Cloud project and authenticate the Google Cloud CLI and Application Default Credentials. Use the [Terraform runbook](infra/gcp/README.md#provision) to provision Cloud Storage, BigQuery, and the runtime identity.
3. Follow the [GCP runbook](docs/gcp-runbook.md#prepare-the-model-and-input) to create the 1,000-row sample, run the direct batch, and exercise Airflow recovery. To inspect the completed batch, look for the `batch_` summary table in the `taxi_predictions` dataset.
4. Stop the lab and remove its cloud resources using the [teardown procedure](infra/gcp/README.md#teardown).

### Verified execution

| Check | Result |
|---|---|
| Terraform | 15 additions, followed by a plan with zero changes |
| Source | 1 Cloud Storage object with 82,914 bytes and 1,000 real TLC rows |
| Quality | 1,000 accepted, 0 rejected, 1,000 scored, 1,000 published, and 1,000 distinct prediction keys |
| Parity | All 1,000 BigQuery feature rows and local predictions matched the original replay exactly. BigQuery readback matched all 1,000 local output records. |
| Recovery | Airflow publication failed before writing on attempt 1. Attempt 2 succeeded, and the DAG completed. |
| Repeat | A second Airflow run reused the same object generation, batch ID, and prediction checksum. It left 1,000 prediction rows and one summary row. |
| Observability | BigQuery job IDs and billing bytes were collected. Cloud Logging showed BigQuery job events for the runtime account. |

The direct run took about 15 seconds. The Airflow recovery and repeat runs took about 41 and 33 seconds. Each run recorded 50 MiB billed in BigQuery job metadata. That is metered query usage. Each batch summary stores its own identifiers and source and model fingerprints. Cloud Storage and BigQuery ran on GCP, and Airflow and MLflow scoring ran locally.

The lab retains one date, a single trusted model version, and a laptop-local scoring handoff. Managed scheduling, production concurrency controls, delayed ground-truth metrics, and cross-worker recovery are future work. Samples and BigQuery tables in the lab use 14-day retention. See the Terraform runbook for cleanup.
