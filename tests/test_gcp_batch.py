"""Offline regression tests for the GCP batch contract."""

import json

import pytest

pytest.importorskip("google.cloud.bigquery")
pytest.importorskip("google.cloud.storage")

from taxi_gcp.batch import Batch


def fixture_batch(tmp_path):
    model = tmp_path / "model"
    model.mkdir()
    (model / "MLmodel").write_text("test model descriptor")
    source = tmp_path / "sample.jsonl"
    source.write_text(json.dumps({
        "row_key": "2024-04:15", "pickup_local": "2024-04-01T12:00:00", "pickup_zone": 161,
    }) + "\n")
    return Batch("test-taxi-project", "us-central1", source, "2024-04-01", model, 1, tmp_path)


def test_batch_identity_pins_source_and_artifacts(tmp_path):
    batch = fixture_batch(tmp_path)
    original = batch.plan()
    assert batch.plan() == original
    (batch.model_dir / "MLmodel").write_text("changed model")
    assert batch.plan()["batch_id"] != original["batch_id"]
    with pytest.raises(ValueError, match="changed after the batch was pinned"):
        batch.stage("upload", original)


def test_duplicate_keys_and_injected_failure_stop_before_cloud_calls(tmp_path):
    batch = fixture_batch(tmp_path)
    original = batch.plan()
    with pytest.raises(RuntimeError, match="Injected failure"):
        batch.stage("publish", original, fail_before_publish=True)
    batch.source.write_text(batch.source.read_text() * 2)
    with pytest.raises(ValueError, match="valid and unique"):
        batch.plan()
