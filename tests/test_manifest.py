"""Tests for the streaming whole-row chunk manifest."""

from __future__ import annotations

import hashlib
import json

from app.manifest import Manifest, build_manifest
from tests.conftest import write_archive


def test_manifest_chunks_are_whole_rows_with_exact_ranges(tmp_path):
    path = tmp_path / "archive.csv"
    rows = write_archive(path, rows=250, seed=31)

    manifest = build_manifest(path, chunk_rows=50)
    raw = path.read_bytes()

    assert manifest.chunk_rows == 50
    assert len(manifest.chunks) == 5  # 250 / 50
    assert manifest.size == len(raw)
    assert manifest.data_start == len(b"timestamp,vehicle,pressure_kpa,note\n")

    # Ranges are contiguous, cover every data byte, and each hash matches.
    assert manifest.chunks[0].start == manifest.data_start
    for prev, chunk in zip(manifest.chunks, manifest.chunks[1:]):
        assert prev.end == chunk.start
    assert manifest.chunks[-1].end == len(raw)
    for chunk in manifest.chunks:
        assert chunk.end - chunk.start == chunk.length
        assert hashlib.sha256(raw[chunk.start:chunk.end]).hexdigest() == chunk.sha256
        assert chunk.rows == 50
        # Every registered vehicle really appears in the chunk's bytes.
        chunk_text = raw[chunk.start:chunk.end].decode("utf-8")
        for vehicle in chunk.vehicles:
            assert f",{vehicle}," in chunk_text

    # The union of registered vehicles equals the archive's vehicle set.
    assert set(manifest.all_vehicles()) == {r[1] for r in rows}
    assert manifest.validate_ranges() == []


def test_manifest_last_chunk_keeps_remainder(tmp_path):
    path = tmp_path / "archive.csv"
    write_archive(path, rows=237, seed=32)
    manifest = build_manifest(path, chunk_rows=50)
    assert [c.rows for c in manifest.chunks] == [50, 50, 50, 50, 37]
    assert manifest.chunks[-1].end == manifest.size


def test_manifest_json_roundtrip(tmp_path):
    path = tmp_path / "archive.csv"
    write_archive(path, rows=120, seed=33)
    manifest = build_manifest(path, chunk_rows=30)
    out = tmp_path / "manifest.json"
    manifest.write_json(out)

    data = json.loads(out.read_text(encoding="utf-8"))
    assert data["format"] == "brake-archive-chunk-manifest/1"
    assert data["chunk_count"] == 4
    loaded = Manifest.load_json(out)
    assert loaded.to_dict() == manifest.to_dict()
    assert loaded.chunks[1].sha256 == manifest.chunks[1].sha256
    assert loaded.chunks[1].vehicles == manifest.chunks[1].vehicles


def test_manifest_rejects_bad_chunk_size(tmp_path):
    path = tmp_path / "archive.csv"
    write_archive(path, rows=10, seed=34)
    try:
        build_manifest(path, chunk_rows=0)
        assert False, "expected ValueError"
    except ValueError:
        pass


def test_manifest_lookup_and_vehicle_index(tmp_path):
    path = tmp_path / "archive.csv"
    write_archive(path, rows=100, seed=35)
    manifest = build_manifest(path, chunk_rows=25)
    chunk = manifest.chunks[2]
    assert manifest.chunk_for_offset(chunk.start + 10) is chunk
    assert manifest.chunk_for_offset(chunk.start) is chunk  # boundary
    for vehicle in chunk.vehicles:
        assert chunk in manifest.chunks_for_vehicle(vehicle)
