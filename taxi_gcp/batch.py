"""Run the BigQuery and local MLflow stages for a content-addressed taxi batch."""

import argparse
from dataclasses import dataclass
from datetime import date, datetime
import hashlib
import json
from pathlib import Path
import re
import time

import google.auth
from google.auth import impersonated_credentials
from google.api_core.exceptions import PreconditionFailed
from google.cloud import bigquery, storage
import mlflow.sklearn
import pandas as pd

from taxi_mlops.common import digest, identity, read_json, write_json
from taxi_mlops.data import FEATURES
from taxi_mlops.models import MODEL, predict

SQL = Path(__file__).parent / "sql"
MAX_BYTES = 100 * 1024 * 1024
RAW_FIELDS = (("row_key", "STRING"), ("pickup_local", "STRING"), ("pickup_zone", "INTEGER"))
PREDICTION_FIELDS = (
    ("row_key", "STRING"), ("prediction_minutes", "FLOAT"), ("batch_id", "STRING"),
    ("model_version", "INTEGER"), ("model_sha256", "STRING"), ("service_date", "DATE"),
)
SUMMARY_FIELDS = (
    ("batch_id", "STRING"), ("source_uri", "STRING"), ("source_sha256", "STRING"),
    ("source_generation", "INTEGER"), ("service_date", "DATE"), ("model_name", "STRING"),
    ("model_version", "INTEGER"), ("model_sha256", "STRING"), ("code_sha256", "STRING"),
    ("predictions_sha256", "STRING"), ("staging_table", "STRING"), ("feature_table", "STRING"),
    ("prediction_table", "STRING"), ("source", "INTEGER"), ("rejected", "INTEGER"),
    ("accepted", "INTEGER"), ("scored", "INTEGER"), ("published", "INTEGER"),
    ("parity_rows", "INTEGER"), ("jobs_json", "STRING"),
)
SCOPE = "https://www.googleapis.com/auth/cloud-platform"


def schema(fields):
    return [bigquery.SchemaField(name, kind) for name, kind in fields]


def code_fingerprint():
    root = SQL.parents[1]
    paths = [
        Path(__file__), SQL / "features.sql", SQL / "reconcile.sql",
        root / "taxi_mlops" / "data.py", root / "taxi_mlops" / "models.py",
    ]
    return identity({str(path.relative_to(root)): digest(path) for path in paths})


@dataclass(frozen=True)
class Batch:
    project: str
    region: str
    source: Path
    service_date: str
    model_dir: Path
    model_version: int
    workdir: Path

    @property
    def runtime(self):
        return f"taxi-batch-runtime@{self.project}.iam.gserviceaccount.com"

    def plan(self):
        if not re.fullmatch(r"[a-z][a-z0-9-]{4,28}[a-z0-9]", self.project):
            raise ValueError("Invalid Google Cloud project ID")
        date.fromisoformat(self.service_date)
        if self.model_version < 1 or not (self.model_dir / "MLmodel").is_file():
            raise ValueError("Supply a trusted MLflow artifact directory and a positive model version")
        contents = self.source.read_bytes()
        keys = set()
        for line in contents.splitlines():
            row = json.loads(line)
            if not isinstance(row, dict) or set(row) != {field for field, _ in RAW_FIELDS}:
                raise ValueError("Each source row must match the raw pickup schema")
            key = row["row_key"]
            if not isinstance(key, str) or not re.fullmatch(r"[0-9]{4}-[0-9]{2}:[0-9]+", key) or key in keys:
                raise ValueError("Source row keys must be valid and unique")
            if row["pickup_zone"] is not None and type(row["pickup_zone"]) is not int:
                raise ValueError("Source pickup_zone must be an integer or null")
            if row["pickup_local"] is not None and not isinstance(row["pickup_local"], str):
                raise ValueError("Source pickup_local must be a string or null")
            keys.add(key)
        if not 1 <= len(keys) <= 10_000:
            raise ValueError("The lab needs 1 to 10,000 source rows")
        content = {
            "sha256": hashlib.sha256(contents).hexdigest(),
            "date": self.service_date,
            "model_version": self.model_version,
            "model_sha256": identity({
                str(path.relative_to(self.model_dir)): digest(path)
                for path in sorted(self.model_dir.rglob("*")) if path.is_file()
            }),
            "code_sha256": code_fingerprint(),
        }
        batch_id = identity(content)
        return {
            **content, "batch_id": batch_id, "source_rows": len(keys),
            "uri": f"gs://{self.project}-taxi-raw/raw/{batch_id}.jsonl",
            "raw_table": f"{self.project}.taxi_staging.raw_{batch_id}",
            "feature_table": f"{self.project}.taxi_staging.features_{batch_id}",
            "prediction_table": f"{self.project}.taxi_predictions.predictions_{batch_id}",
            "summary_table": f"{self.project}.taxi_predictions.batch_{batch_id}",
        }

    def clients(self):
        source, _ = google.auth.default(scopes=[SCOPE])
        credential = impersonated_credentials.Credentials(
            source_credentials=source, target_principal=self.runtime, target_scopes=[SCOPE],
        )
        return (
            storage.Client(project=self.project, credentials=credential),
            bigquery.Client(project=self.project, location=self.region, credentials=credential),
        )

    def stage(self, step, plan, *, fail_before_publish=False):
        current = self.plan()
        if any(plan.get(key) != value for key, value in current.items()):
            raise ValueError("The source, model, or code changed after the batch was pinned")
        if step == "publish" and fail_before_publish:
            raise RuntimeError("Injected failure before prediction publication")

        storage_client, bq = self.clients()
        if step == "upload":
            blob = storage.Blob.from_string(plan["uri"], client=storage_client)
            blob.metadata = {"sha256": plan["sha256"], "batch_id": plan["batch_id"]}
            upload_state = "created"
            try:
                blob.upload_from_filename(self.source, content_type="application/x-ndjson", if_generation_match=0)
            except PreconditionFailed:
                blob.reload()
                existing = blob.download_as_bytes(if_generation_match=blob.generation)
                if hashlib.sha256(existing).hexdigest() != plan["sha256"]:
                    raise ValueError("Existing Cloud Storage object has a different checksum")
                upload_state = "reused"
            return {**plan, "source_generation": int(blob.generation), "upload_state": upload_state}
        if step == "load":
            config = bigquery.LoadJobConfig(
                schema=schema(RAW_FIELDS), source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
                write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE, max_bad_records=0,
            )
            job = bq.load_table_from_uri(plan["uri"], plan["raw_table"], job_config=config,
                                         job_id_prefix="taxi_raw_")
            job.result(timeout=120)
            if job.output_rows != plan["source_rows"]:
                raise ValueError("Raw load row count differs from the validated input")
            return {**plan, "raw_job": job.job_id}
        if step == "features":
            raw = bq.get_table(plan["raw_table"])
            if raw.schema != schema(RAW_FIELDS) or raw.num_rows != plan["source_rows"]:
                raise ValueError("Staging table schema or count differs from validated source")
            config = self.query_config(plan, include_lineage=False)
            config.destination = plan["feature_table"]
            config.write_disposition = bigquery.WriteDisposition.WRITE_TRUNCATE
            job = bq.query((SQL / "features.sql").read_text().format(**plan), job_config=config,
                           job_id_prefix="taxi_features_")
            job.result(timeout=120)
            accepted = bq.get_table(plan["feature_table"]).num_rows
            if not 0 < accepted <= plan["source_rows"]:
                raise ValueError("No valid pickups or invalid feature row count")
            return {**plan, "features_job": job.job_id, "accepted": accepted}
        if step == "score":
            return self.score(bq, plan)
        if step == "publish":
            path = self.prediction_path(plan)
            if digest(path) != plan["predictions_sha256"]:
                raise ValueError("Local predictions changed after scoring")
            job = self.load_json(bq, read_json(path), plan["prediction_table"], PREDICTION_FIELDS, "publish")
            if job.output_rows != plan["scored"]:
                raise ValueError("Prediction load count differs from scored count")
            return {**plan, "publish_job": job.job_id}
        if step == "validate":
            return self.reconcile(bq, plan)
        raise ValueError(f"Unknown stage {step!r}")

    def query_config(self, plan, *, include_lineage=True):
        params = [bigquery.ScalarQueryParameter("service_date", "DATE", date.fromisoformat(self.service_date))]
        if include_lineage:
            params.extend([
                bigquery.ScalarQueryParameter("batch_id", "STRING", plan["batch_id"]),
                bigquery.ScalarQueryParameter("model_version", "INT64", self.model_version),
                bigquery.ScalarQueryParameter("model_sha256", "STRING", plan["model_sha256"]),
            ])
        return bigquery.QueryJobConfig(maximum_bytes_billed=MAX_BYTES, query_parameters=params,
                                       labels={"pipeline": "taxi-batch"})

    def prediction_path(self, plan):
        return self.workdir / plan["batch_id"] / "predictions.json"

    def score(self, bq, plan):
        sql = f"SELECT * FROM `{plan['feature_table']}` ORDER BY row_key"
        job = bq.query(sql, job_config=bigquery.QueryJobConfig(maximum_bytes_billed=MAX_BYTES),
                       job_id_prefix="taxi_read_features_")
        rows = [dict(row.items()) for row in job.result(timeout=120)]
        if len(rows) != plan["accepted"] or len({row["row_key"] for row in rows}) != len(rows):
            raise ValueError("Feature read count or key uniqueness check failed")
        frame = pd.DataFrame(rows)
        values = predict(mlflow.sklearn.load_model(str(self.model_dir)), frame)

        reference_path = self.source.with_suffix(".reference.json")
        parity_rows = 0
        if reference_path.is_file():
            reference = read_json(reference_path)
            expected = reference["rows"]
            if reference["sample_sha256"] != plan["sha256"] or reference["model_version"] != self.model_version:
                raise ValueError("Local reference belongs to a different sample or model version")
            if set(expected) != {row["row_key"] for row in rows}:
                raise ValueError("Cloud feature keys diverged from the local replay")
            for row, value in zip(rows, values, strict=True):
                example = expected[row["row_key"]]
                if (any(row[field] != example[field] for field in FEATURES)
                        or row["pickup_at"] != datetime.fromisoformat(example["pickup_at"])
                        or float(value) != example["prediction_minutes"]):
                    raise ValueError(f"Cloud feature or prediction parity failed at {row['row_key']}")
            parity_rows = len(rows)

        predictions = [
            {"row_key": row["row_key"], "prediction_minutes": float(value),
             "batch_id": plan["batch_id"], "model_version": self.model_version,
             "model_sha256": plan["model_sha256"], "service_date": self.service_date}
            for row, value in zip(rows, values, strict=True)
        ]
        path = self.prediction_path(plan)
        write_json(path, predictions)
        return {**plan, "scored": len(predictions), "parity_rows": parity_rows,
                "predictions_sha256": digest(path), "read_features_job": job.job_id}

    @staticmethod
    def load_json(bq, rows, target, fields, step):
        config = bigquery.LoadJobConfig(schema=schema(fields), max_bad_records=0,
                                       write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE)
        job = bq.load_table_from_json(rows, target, job_config=config, job_id_prefix=f"taxi_{step}_")
        job.result(timeout=120)
        return job

    def reconcile(self, bq, plan):
        job = bq.query((SQL / "reconcile.sql").read_text().format(**plan),
                       job_config=self.query_config(plan), job_id_prefix="taxi_reconcile_")
        counts = dict(next(iter(job.result(timeout=120))).items())
        invalid = ("invalid_predictions", "key_mismatches", "features_without_source")
        if (counts["source"] != counts["unique_source"] or counts["source"] != plan["source_rows"]
                or counts["accepted"] != counts["unique_features"]
                or counts["accepted"] != plan["accepted"] or counts["accepted"] != plan["scored"]
                or counts["published"] != counts["unique_predictions"] or counts["published"] != plan["scored"]
                or counts["rejected"] < 0 or any(counts[name] for name in invalid)
                or bq.get_table(plan["prediction_table"]).schema != schema(PREDICTION_FIELDS)):
            raise ValueError(f"Prediction reconciliation failed: {counts}")
        plan = {**plan, "validate_job": job.job_id}
        summary = {
            "batch_id": plan["batch_id"], "source_uri": plan["uri"], "source_sha256": plan["sha256"],
            "source_generation": plan["source_generation"], "service_date": self.service_date,
            "model_name": MODEL, "model_version": self.model_version, "model_sha256": plan["model_sha256"],
            "code_sha256": plan["code_sha256"], "predictions_sha256": plan["predictions_sha256"],
            "staging_table": plan["raw_table"], "feature_table": plan["feature_table"],
            "prediction_table": plan["prediction_table"], "scored": plan["scored"],
            "parity_rows": plan["parity_rows"], "jobs_json": json.dumps(
                {name: value for name, value in plan.items() if name.endswith("_job")}, sort_keys=True),
            **{name: counts[name] for name in ("source", "accepted", "rejected", "published")},
        }
        metadata = self.load_json(bq, [summary], plan["summary_table"], SUMMARY_FIELDS, "summary")
        result = {**summary, "summary_table": plan["summary_table"], "summary_job": metadata.job_id,
                  "upload_state": plan["upload_state"], "validation": counts}
        write_json(self.workdir / plan["batch_id"] / "summary.json", result)
        return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=["prepare", "upload", "load", "features", "score", "publish", "validate", "run"])
    parser.add_argument("--project", required=True)
    parser.add_argument("--region", default="us-central1")
    parser.add_argument("--source", type=Path, required=True)
    parser.add_argument("--date", default="2024-04-01")
    parser.add_argument("--model-dir", type=Path, required=True)
    parser.add_argument("--model-version", type=int, default=1)
    parser.add_argument("--workdir", type=Path, required=True)
    parser.add_argument("--metadata", help="JSON output of the previous stage")
    parser.add_argument("--fail-before-publish", action="store_true")
    args = parser.parse_args()
    batch = Batch(args.project, args.region, args.source.resolve(), args.date, args.model_dir.resolve(),
                  args.model_version, args.workdir.resolve())
    started = time.monotonic()
    result = json.loads(args.metadata) if args.metadata else batch.plan()
    if args.step == "run":
        for step in ("upload", "load", "features", "score", "publish", "validate"):
            result = batch.stage(step, result, fail_before_publish=args.fail_before_publish)
    elif args.step != "prepare":
        result = batch.stage(args.step, result, fail_before_publish=args.fail_before_publish)
    print(json.dumps({**result, "invocation_seconds": round(time.monotonic() - started, 3)}, sort_keys=True))


if __name__ == "__main__":
    main()
