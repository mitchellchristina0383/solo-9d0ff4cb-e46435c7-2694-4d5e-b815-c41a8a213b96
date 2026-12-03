"""Tests for chunk manifests + dual-disk verified failover and the shared
chunk reader (including mid-stream catch-up and queue overflow rebasing)."""

from __future__ import annotations

import os
import shutil
import time

import pytest

from app.chunk_store import ChunkStore
from app.manifest import build_manifest
from app.redundant import RedundantArchiveReader, RedundantQueryManager
from app.scenario import ScenarioRuntime
from tests.conftest import naive_query, write_clustered_archive


VEHICLES = ("V-ALPHA", "V-BETA", "V-GAMMA")


def wait_until(predicate, timeout=30.0, interval=0.01):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    raise AssertionError("condition not met before timeout")


def build_stack(tmp_path, scenario, *, chunk_rows=40, delay=0.0, queue_limit=4096,
                rows_per_vehicle=120, runtime_name="runtime"):
    csv_path = tmp_path / "archive.csv"
    rows = write_clustered_archive(csv_path, rows_per_vehicle=rows_per_vehicle)
    manifest = build_manifest(csv_path, chunk_rows=chunk_rows)
    runtime = ScenarioRuntime(tmp_path / runtime_name, csv_path, manifest)
    layout = runtime.prepare(scenario)
    store = ChunkStore(manifest, layout.disk_tuples())
    reader = RedundantArchiveReader(
        manifest, store, queue_limit=queue_limit, delay=delay,
        pristine_path=str(csv_path),
    )
    manager = RedundantQueryManager(reader)
    return {
        "csv": csv_path, "rows": rows, "manifest": manifest, "layout": layout,
        "store": store, "reader": reader, "manager": manager,
    }


def read_all(sub):
    return [record.text for record in sub]


# ---------------------------------------------------------------------------
# Store / manifest verification
# ---------------------------------------------------------------------------

def test_healthy_scan_reads_each_chunk_once_from_original(tmp_path):
    stack = build_stack(tmp_path, "healthy")
    reader, store, manifest = stack["reader"], stack["store"], stack["manifest"]
    try:
        sub = reader.subscribe()
        texts = read_all(sub)
        assert len(texts) == len(stack["rows"])
        stats = reader.stats()
        assert stats["physical_rows"] == len(stack["rows"])
        assert stats["chunks_missing"] == 0
        disks = {d["id"]: d for d in store.disk_stats_list()}
        # The scan reads every data byte of every chunk from disk A exactly
        # once; the mirror is never touched while the original is healthy.
        assert disks["A"]["bytes_read"] == manifest.size - manifest.data_start
        assert disks["A"]["checksum_failures"] == 0
        assert disks["B"]["bytes_read"] == 0
        assert disks["B"]["chunks_verified"] == 0
    finally:
        reader.close()
        store.close()


def test_unreadable_original_disk_falls_back_to_mirror(tmp_path):
    csv_path = tmp_path / "archive.csv"
    write_clustered_archive(csv_path)
    manifest = build_manifest(csv_path, chunk_rows=40)
    mirror = tmp_path / "mirror.csv"
    shutil.copyfile(csv_path, mirror)

    store = ChunkStore(
        manifest,
        [("A", "原盘", str(tmp_path / "missing-original.csv")),
         ("B", "镜像", str(mirror))],
    )
    try:
        acquisition = store.acquire(0)
        assert acquisition is not None
        assert acquisition.source_disk == "B"
        assert acquisition.attempts[0].disk_id == "A"
        assert acquisition.attempts[0].ok is False
        assert "unreadable" in (acquisition.attempts[0].error or "")
        disks = {d["id"]: d for d in store.disk_stats_list()}
        assert disks["A"]["read_errors"] == 1
        assert disks["A"]["bytes_read"] == 0
        assert disks["B"]["chunks_verified"] == 1
        # Every chunk still comes from the mirror.
        for idx in range(len(manifest.chunks)):
            assert store.acquire(idx) is not None
    finally:
        store.close()


def test_corrupt_original_chunk_fails_checksum_and_mirror_serves(tmp_path):
    stack = build_stack(tmp_path, "staggered")
    reader, store, layout = stack["reader"], stack["store"], stack["layout"]
    try:
        a_bad = layout.plan.chunks_for_disk("A")[0]
        b_bad = layout.plan.chunks_for_disk("B")[0]
        # Direct acquisition of A's damaged chunk: A fails, B (different chunk
        # is healthy in staggered) serves it.
        acq = store.acquire(a_bad)
        assert acq is not None and acq.source_disk == "B"
        assert acq.attempts[0].ok is False
        assert "SHA-256 mismatch" in acq.attempts[0].error
        # B's own damaged chunk is bad on B but the store tries A first,
        # which is healthy for that chunk.
        acq2 = store.acquire(b_bad)
        assert acq2 is not None and acq2.source_disk == "A"
    finally:
        reader.close()
        store.close()


# ---------------------------------------------------------------------------
# Scenario-level query correctness
# ---------------------------------------------------------------------------

def test_staggered_corruption_all_queries_exact_with_midstream_add(tmp_path):
    stack = build_stack(tmp_path, "staggered", delay=0.002)
    reader, manager = stack["reader"], stack["manager"]
    rows = stack["rows"]
    try:
        first = manager.start("V-ALPHA", None, 680.0)
        time.sleep(0.12)
        # Mid-stream supplementary query on the beta block.
        second = manager.start("V-BETA", None, 680.0)
        time.sleep(0.05)
        third = manager.start("V-GAMMA", 500.0, 700.0)

        wait_until(lambda: first.done and second.done and third.done, timeout=40)
        assert not first.error and not second.error and not third.error

        expected = {
            "V-ALPHA": naive_query(rows, "V-ALPHA", None, 680.0),
            "V-BETA": naive_query(rows, "V-BETA", None, 680.0),
            "V-GAMMA": naive_query(rows, "V-GAMMA", 500.0, 700.0),
        }
        for run, vehicle in ((first, "V-ALPHA"), (second, "V-BETA"), (third, "V-GAMMA")):
            ref = expected[vehicle]
            assert run.count == len(ref), (vehicle, run.count, len(ref))
            assert [e["timestamp"] for e in run.earliest] == [x[0] for x in ref[:20]]
            d = run.to_dict()
            assert d["complete"] is True and d["missing_chunk_count"] == 0

        stats = reader.stats()
        assert stats["chunks_missing"] == 0
        assert stats["chunks_recovered"] >= 1  # A's bad chunk recovered from B
        disks = {d["id"]: d for d in stack["store"].disk_stats_list()}
        assert disks["A"]["checksum_failures"] >= 1
        assert disks["B"]["bytes_read"] > 0     # mirror physically supplied a chunk
        assert second.sub.catch_up_rows > 0     # mid query replayed the prefix
        assert second.sub.catch_up_rows + second.sub.shared_rows == len(rows)
    finally:
        reader.close()
        stack["store"].close()


def test_same_chunk_corruption_flags_only_affected_vehicle_and_others_exact(tmp_path):
    stack = build_stack(tmp_path, "same", delay=0.004)
    reader, manager, layout, manifest = (
        stack["reader"], stack["manager"], stack["layout"], stack["manifest"]
    )
    rows = stack["rows"]
    try:
        missing_idx = layout.plan.chunks_for_disk("A")[0]
        missing_chunk = manifest.chunks[missing_idx]
        affected_vehicle = missing_chunk.vehicles[0]
        unaffected = [v for v in VEHICLES if v not in missing_chunk.vehicles]
        assert unaffected, "clustered fixture must leave another vehicle untouched"

        affected_run = manager.start(affected_vehicle, None, 680.0)
        time.sleep(0.15)
        # Mid-stream query for an unaffected vehicle must stay exact.
        ok_run = manager.start(unaffected[0], None, 680.0)

        wait_until(lambda: affected_run.done and ok_run.done, timeout=40)

        d = affected_run.to_dict()
        assert d["complete"] is False
        assert d["incomplete"] is True
        assert d["missing_chunk_count"] == 1
        mc = d["missing_chunks"][0]
        assert mc["index"] == missing_idx
        assert mc["start"] == missing_chunk.start
        assert mc["end"] == missing_chunk.end
        assert mc["sha256"] == missing_chunk.sha256
        assert mc["vehicles"] == list(missing_chunk.vehicles)
        assert {a["disk"]: (a["ok"], a["error"]) for a in mc["attempts"]}["A"][0] is False
        assert {a["disk"]: (a["ok"], a["error"]) for a in mc["attempts"]}["B"][0] is False

        ref_ok = naive_query(rows, unaffected[0], None, 680.0)
        assert ok_run.to_dict()["complete"] is True
        assert ok_run.count == len(ref_ok)
        assert [e["timestamp"] for e in ok_run.earliest] == [x[0] for x in ref_ok[:20]]
        assert ok_run.sub.catch_up_rows > 0  # it joined mid-scan

        stats = reader.stats()
        assert stats["chunks_missing"] == 1
        assert [m["index"] for m in stats["missing_chunks"]] == [missing_idx]
        entry = stats["chunk_status"][missing_idx]
        assert entry["state"] == "missing" and entry["a_ok"] is False and entry["b_ok"] is False
        # Rows of the lost chunk were never counted: physical rows exclude them.
        assert stats["physical_rows"] == len(rows) - missing_chunk.rows
    finally:
        reader.close()
        stack["store"].close()


def test_same_fault_midstream_affected_query_also_incomplete(tmp_path):
    stack = build_stack(tmp_path, "same", delay=0.004)
    reader, manager, layout = stack["reader"], stack["manager"], stack["layout"]
    try:
        missing_vehicles = layout.plan.targets[0].vehicles
        first = manager.start(missing_vehicles[0], 400.0, 800.0)
        time.sleep(0.1)
        # Add a second query for another vehicle inside the same lost chunk.
        second_vehicle = missing_vehicles[1] if len(missing_vehicles) > 1 else missing_vehicles[0]
        second = manager.start(second_vehicle, None, None)
        wait_until(lambda: first.done and second.done, timeout=40)
        assert first.to_dict()["complete"] is False
        assert second.to_dict()["complete"] is False
        assert second.to_dict()["missing_chunk_count"] == 1
    finally:
        reader.close()
        stack["store"].close()
        stack["store"].close()


# ---------------------------------------------------------------------------
# Queue overflow / rebase under the chunk reader
# ---------------------------------------------------------------------------

def test_redundant_catch_up_overflow_rebases_and_delivers_all_rows(tmp_path):
    stack = build_stack(tmp_path, "healthy", chunk_rows=20, delay=0.002, queue_limit=4,
                        rows_per_vehicle=100)
    reader = stack["reader"]
    try:
        first = reader.subscribe()
        time.sleep(0.15)
        late = reader.subscribe()
        time.sleep(0.15)

        first_texts = read_all(first)
        assert len(first_texts) == 300

        late_texts = read_all(late)
        assert late_texts == first_texts
        stats = reader.stats()
        assert stats["physical_rows"] == 300
        assert stats["rebases"] > 0
        assert late.catch_up_rows + late.shared_rows == 300
    finally:
        reader.close()
        stack["store"].close()


def test_cancel_one_query_keeps_redundant_scan_going(tmp_path):
    stack = build_stack(tmp_path, "staggered", delay=0.002)
    reader, manager = stack["reader"], stack["manager"]
    rows = stack["rows"]
    try:
        a = manager.start("V-ALPHA", 500.0, 700.0)
        time.sleep(0.1)
        b = manager.start("V-BETA", 500.0, 700.0)
        time.sleep(0.05)
        manager.cancel(b.run_id)
        wait_until(lambda: a.done, timeout=40)
        assert b.cancelled
        assert not a.error
        assert a.count == len(naive_query(rows, "V-ALPHA", 500.0, 700.0))
        assert a.sub.catch_up_rows + a.sub.shared_rows == len(rows)
    finally:
        reader.close()
        stack["store"].close()
        stack["store"].close()
