"""End-to-end API tests for the two-disk redundancy demo and reset samples."""

from __future__ import annotations

import time

import pytest

from app import create_app
from tests.conftest import naive_query, write_clustered_archive, write_archive


def wait_for(predicate, client, timeout=40.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        snapshot = client.get("/api/state").get_json()
        if predicate(snapshot):
            return snapshot
        time.sleep(0.02)
    raise AssertionError("timed out waiting for API state")


def start(client, vehicle, low=None, high=None):
    response = client.post(
        "/api/queries", json={"vehicle": vehicle, "low": low, "high": high}
    )
    assert response.status_code == 201, response.get_data(as_text=True)
    return response.get_json()


@pytest.fixture
def clustered_client(tmp_path):
    path = tmp_path / "clustered.csv"
    rows = write_clustered_archive(path, rows_per_vehicle=120)
    app = create_app(
        {
            "TESTING": True,
            "ARCHIVE_PATH": str(path),
            "DISK_RUNTIME_DIR": str(tmp_path / "runtime"),
            "DEFAULT_SCENARIO": "staggered",
            "SLOW_DELAY_MS": 2.0,
            "QUEUE_LIMIT": 128,
            "CHUNK_ROWS": 40,
        }
    )
    with app.test_client() as client:
        yield client, rows
    app.extensions["demo"].close()


@pytest.fixture
def random_client(tmp_path):
    path = tmp_path / "archive.csv"
    rows = write_archive(path, rows=500, seed=41)
    app = create_app(
        {
            "TESTING": True,
            "ARCHIVE_PATH": str(path),
            "DISK_RUNTIME_DIR": str(tmp_path / "runtime"),
            "DEFAULT_SCENARIO": "staggered",
            "SLOW_DELAY_MS": 1.0,
            "QUEUE_LIMIT": 128,
            "CHUNK_ROWS": 25,
        }
    )
    with app.test_client() as client:
        yield client, rows
    app.extensions["demo"].close()


def test_manifest_endpoint_lists_chunk_metadata(clustered_client):
    client, _ = clustered_client
    response = client.get("/api/manifest")
    assert response.status_code == 200
    manifest = response.get_json()["manifest"]
    assert manifest["chunk_count"] == 9  # 360 rows / 40
    chunk = manifest["chunks"][0]
    assert {"index", "start", "end", "sha256", "vehicles", "rows"} <= set(chunk)
    assert len(chunk["sha256"]) == 64
    # Clustered fixture: first chunk only contains V-ALPHA.
    assert chunk["vehicles"] == ["V-ALPHA"]

    state = client.get("/api/state").get_json()
    assert state["ok"] is True
    assert state["scenario"] == "staggered"
    red = state["redundancy"]
    assert [d["id"] for d in red["disks"]] == ["A", "B"]
    assert [d["label"] for d in red["disks"]] == ["原盘", "镜像"]
    assert red["plan"]["disk_a_chunks"] and red["plan"]["disk_b_chunks"]
    assert state["manifest"]["vehicles"] == ["V-ALPHA", "V-BETA", "V-GAMMA"]


def test_index_renders_scenario_controls(clustered_client):
    client, _ = clustered_client
    html = client.get("/").get_data(as_text=True)
    assert 'value="staggered"' in html
    assert 'value="same"' in html
    assert 'id="chunk-grid"' in html
    assert 'data-k="disk_a_bytes"' in html
    assert 'data-k="disk_b_bytes"' in html


def test_reset_requires_known_scenario(clustered_client):
    client, _ = clustered_client
    response = client.post("/api/reset", json={"scenario": "nope"})
    assert response.status_code == 400
    assert "error" in response.get_json()


def test_staggered_api_queries_exact_and_both_disks_read(clustered_client):
    client, rows = clustered_client
    first = start(client, "V-ALPHA", None, 680)
    time.sleep(0.2)
    second = start(client, "V-BETA", None, 680)

    snapshot = wait_for(
        lambda s: all(r["done"] for r in s["runs"]), client, timeout=60
    )
    runs = {r["run_id"]: r for r in snapshot["runs"]}
    red = snapshot["redundancy"]
    disks = {d["id"]: d for d in red["disks"]}

    assert disks["A"]["bytes_read"] > 0
    assert disks["B"]["bytes_read"] > 0
    assert disks["A"]["checksum_failures"] >= 1
    assert snapshot["archive"]["chunks_recovered"] >= 1
    assert snapshot["archive"]["chunks_missing"] == 0

    for run_id, vehicle, low, high in (
        (first["run_id"], "V-ALPHA", None, 680.0),
        (second["run_id"], "V-BETA", None, 680.0),
    ):
        run = runs[run_id]
        ref = naive_query(rows, vehicle, low, high)
        assert run["complete"] is True
        assert run["count"] == len(ref)
        assert [e["timestamp"] for e in run["earliest"]] == [x[0] for x in ref[:20]]
    assert runs[second["run_id"]]["scan"]["catch_up_rows"] > 0


def test_same_chunk_api_marks_affected_and_keeps_other_exact(clustered_client):
    client, rows = clustered_client
    reset = client.post("/api/reset", json={"scenario": "same"}).get_json()
    missing_idx = reset["redundancy"]["plan"]["disk_a_chunks"][0]
    manifest = client.get("/api/manifest").get_json()["manifest"]
    missing_chunk = next(c for c in manifest["chunks"] if c["index"] == missing_idx)
    affected = missing_chunk["vehicles"][0]
    unaffected = [v for v in ("V-ALPHA", "V-BETA", "V-GAMMA") if v not in missing_chunk["vehicles"]][0]

    affected_run = start(client, affected, None, 680)
    time.sleep(0.15)
    ok_run = start(client, unaffected, None, 680)
    # A third query added mid-scan for the same affected block set.
    mid_run = start(client, affected, 400, 800)

    snapshot = wait_for(
        lambda s: all(r["done"] for r in s["runs"]), client, timeout=60
    )
    runs = {r["run_id"]: r for r in snapshot["runs"]}
    red = snapshot["redundancy"]

    assert len(red["missing_chunks"]) == 1
    assert red["missing_chunks"][0]["index"] == missing_idx
    disks = {d["id"]: d for d in red["disks"]}
    assert disks["A"]["checksum_failures"] >= 1
    assert disks["B"]["checksum_failures"] >= 1

    ar = runs[affected_run["run_id"]]
    mr = runs[mid_run["run_id"]]
    orun = runs[ok_run["run_id"]]
    assert ar["complete"] is False and ar["missing_chunk_count"] == 1
    assert ar["missing_chunks"][0]["sha256"] == missing_chunk["sha256"]
    assert len(ar["missing_chunks"][0]["attempts"]) == 2
    assert mr["complete"] is False

    ref = naive_query(rows, unaffected, None, 680.0)
    assert orun["complete"] is True
    assert orun["count"] == len(ref)
    assert [e["timestamp"] for e in orun["earliest"]] == [x[0] for x in ref[:20]]
    assert orun["scan"]["catch_up_rows"] > 0


def test_reset_back_to_staggered_clears_missing(random_client):
    client, rows = random_client
    client.post("/api/reset", json={"scenario": "same"})
    run = start(client, "A-1", 500, 700)
    snapshot = wait_for(lambda s: all(r["done"] for r in s["runs"]), client, timeout=60)
    assert snapshot["redundancy"]["plan"]["scenario"] == "same"

    reset = client.post("/api/reset", json={"scenario": "staggered"}).get_json()
    assert reset["runs"] == []
    assert reset["scenario"] == "staggered"
    assert reset["archive"]["physical_rows"] == 0
    assert reset["redundancy"]["missing_chunks"] == []

    run2 = start(client, "A-1", 500, 700)
    snapshot = wait_for(lambda s: all(r["done"] for r in s["runs"]), client, timeout=60)
    r = next(r for r in snapshot["runs"] if r["run_id"] == run2["run_id"])
    ref = naive_query(rows, "A-1", 500.0, 700.0)
    assert r["complete"] is True
    assert r["count"] == len(ref)
    assert snapshot["archive"]["chunks_missing"] == 0
