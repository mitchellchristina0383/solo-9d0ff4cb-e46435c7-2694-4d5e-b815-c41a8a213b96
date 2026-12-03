"""Shared fixtures: small, deterministic CSV archives."""

from __future__ import annotations

import csv
import random
from datetime import datetime, timedelta, timezone

import pytest


def write_archive(path, rows: int, seed: int = 7, step_seconds: int = 60) -> list:
    """Write a deterministic archive and return the raw rows (data only)."""
    rng = random.Random(seed)
    vehicles = ["A-1", "A-2", "B-1", "B-2", "C-1"]
    start = datetime(2025, 1, 1, tzinfo=timezone.utc)
    data = []
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(["timestamp", "vehicle", "pressure_kpa", "note"])
        ts = start
        for i in range(rows):
            vehicle = vehicles[rng.randrange(len(vehicles))]
            pressure = round(rng.gauss(600, 40), 2)
            note = "x"
            roll = rng.random()
            if roll < 0.15:
                pressure = round(rng.uniform(400, 500), 2)
            elif roll < 0.30:
                pressure = round(rng.uniform(700, 800), 2)
            writer.writerow([ts.strftime("%Y-%m-%dT%H:%M:%SZ"), vehicle, f"{pressure:.2f}", note])
            data.append((ts.strftime("%Y-%m-%dT%H:%M:%SZ"), vehicle, pressure, note))
            ts += timedelta(seconds=step_seconds)
    return data


def naive_query(data, vehicle, low, high):
    """Reference implementation used to check the streaming query."""
    out = []
    for ts, veh, pressure, note in data:
        if veh != vehicle:
            continue
        if (low is not None and pressure < low) or (high is not None and pressure > high):
            out.append((ts, veh, pressure))
    return out


@pytest.fixture
def archive_path(tmp_path):
    path = tmp_path / "archive.csv"
    rows = write_archive(path, rows=400, seed=11)
    return path, rows


def raw_line(row) -> str:
    ts, vehicle, pressure, note = row
    return f"{ts},{vehicle},{pressure:.2f},{note}"


def write_clustered_archive(
    path,
    vehicles=("V-ALPHA", "V-BETA", "V-GAMMA"),
    rows_per_vehicle: int = 120,
    seed: int = 99,
) -> list:
    """Write an archive where each vehicle owns a contiguous time block.

    With ``chunk_rows`` dividing ``rows_per_vehicle``, whole-row chunks map to
    a single vehicle subset, which makes same-chunk fault tests deterministic.
    """
    rng = random.Random(seed)
    start = datetime(2025, 2, 1, tzinfo=timezone.utc)
    data = []
    ts = start
    with open(path, "w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(["timestamp", "vehicle", "pressure_kpa", "note"])
        for vehicle in vehicles:
            for _ in range(rows_per_vehicle):
                pressure = round(rng.gauss(600.0, 15.0), 2)
                note = "routine"
                roll = rng.random()
                if roll < 0.2:
                    pressure = round(rng.uniform(420.0, 500.0), 2)
                    note = "low-pressure"
                elif roll < 0.4:
                    pressure = round(rng.uniform(710.0, 790.0), 2)
                    note = "high-pressure"
                ts_text = ts.strftime("%Y-%m-%dT%H:%M:%SZ")
                writer.writerow([ts_text, vehicle, f"{pressure:.2f}", note])
                data.append((ts_text, vehicle, pressure, note))
                ts += timedelta(seconds=60)
    return data
