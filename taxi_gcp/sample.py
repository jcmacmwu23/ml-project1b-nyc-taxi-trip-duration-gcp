"""Extract a deterministic public TLC sample and its local replay reference."""

import argparse
from datetime import date
import json
from pathlib import Path

from taxi_mlops.common import digest, read_json, verify_files, write_json
from taxi_mlops.data import connect, schema, snapshot_dir


def prepare(root, snapshot, service_date, limit, output):
    if not 1 <= limit <= 10_000:
        raise ValueError("Sample size must be from 1 to 10,000 rows")
    service_date = date.fromisoformat(service_date).isoformat()
    month = service_date[:7]
    snapshot_path = snapshot_dir(root, snapshot)
    manifest = read_json(snapshot_path / "manifest.json")
    source = next(item for item in manifest["sources"] if item["month"] == month)
    pickups_name = f"pickups-{month}.parquet"
    verify_files(snapshot_path, {pickups_name: manifest["files"][pickups_name]})
    raw = root / "raw" / f"yellow_tripdata_{month}.parquet"
    if digest(raw) != source["sha256"]:
        raise ValueError("Cached TLC file differs from the normalized snapshot source")

    partition = root / "predictions" / service_date
    active = read_json(partition / "active.json")
    run = partition / "runs" / active["run_id"]
    if digest(run / "manifest.json") != active["manifest_sha256"]:
        raise ValueError("Local reference manifest checksum mismatch")
    local = read_json(run / "manifest.json")
    predictions = run / "predictions.parquet"
    if local["snapshot"] != snapshot or digest(predictions) != local["sha256"]:
        raise ValueError("Local prediction reference does not match this snapshot")

    with connect() as con:
        schema(con, raw)
        rows = con.execute(
            """
            WITH sample AS (
              SELECT row_key, pickup_at, pickup_zone, pickup_hour, pickup_weekday,
                     split_part(row_key, ':', 2)::BIGINT AS source_row
              FROM read_parquet(?) WHERE service_date = ?::DATE
              ORDER BY md5(row_key), row_key LIMIT ?
            )
            SELECT row_key, tpep_pickup_datetime::TIMESTAMP, raw.PULocationID,
                   CAST(pickup_at AS VARCHAR), pickup_zone, pickup_hour, pickup_weekday, prediction_minutes
            FROM sample
            JOIN read_parquet(?, file_row_number=true) AS raw ON sample.source_row = raw.file_row_number
            JOIN read_parquet(?) USING (row_key)
            ORDER BY row_key
            """,
            [str(snapshot_path / pickups_name), service_date, limit, str(raw), str(predictions)],
        ).fetchall()
    if len(rows) != limit:
        raise ValueError(f"Expected {limit} joined sample rows, found {len(rows)}")

    output.parent.mkdir(parents=True, exist_ok=True)
    reference = {}
    with output.open("w", encoding="utf-8", newline="\n") as stream:
        for key, pickup_local, zone, pickup_at, pickup_zone, hour, weekday, prediction in rows:
            stream.write(json.dumps({
                "row_key": key, "pickup_local": pickup_local.isoformat(), "pickup_zone": zone,
            }, separators=(",", ":")) + "\n")
            reference[key] = {
                "pickup_at": pickup_at, "pickup_zone": pickup_zone,
                "pickup_hour": hour, "pickup_weekday": weekday, "prediction_minutes": prediction,
            }
    write_json(output.with_suffix(".reference.json"), {
        "source_url": source["url"], "source_sha256": source["sha256"], "snapshot": snapshot,
        "sample_sha256": digest(output), "model_version": local["version"], "rows": reference,
    })


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--snapshot", required=True)
    parser.add_argument("--date", default="2024-04-01")
    parser.add_argument("--limit", type=int, default=1_000)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    prepare(args.root.resolve(), args.snapshot, args.date, args.limit, args.output)


if __name__ == "__main__":
    main()
