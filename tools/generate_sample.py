#!/usr/bin/env python3
"""Generate the built-in, time-ordered brake-test sample archive.

Deterministic for a fixed seed.  Output columns:

    timestamp,vehicle,pressure_kpa,note

The timestamps are strictly increasing.  Pressure values are mostly normal and
a small fraction deliberately fall outside the common inspection window so the
sample queries have something to count.
"""

from __future__ import annotations

import argparse
import csv
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

VEHICLES = [
    "CRH1-001",
    "CRH1-002",
    "CRH2-010",
    "CRH2-042",
    "CRH3-007",
    "CRH5-015",
    "CRH6-021",
    "CR400-101",
    "CR400-102",
    "CR300-201",
    "CR200-301",
    "DJ-900",
]


def generate(path: Path, rows: int, seed: int, start: datetime, step_seconds: int) -> None:
    rng = random.Random(seed)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.writer(fh, lineterminator="\n")
        writer.writerow(["timestamp", "vehicle", "pressure_kpa", "note"])
        ts = start
        for index in range(rows):
            vehicle = VEHICLES[(index * 7 + rng.randrange(3)) % len(VEHICLES)]
            pressure = rng.gauss(600.0, 18.0)
            note = "routine"
            roll = rng.random()
            if roll < 0.012:
                pressure = rng.uniform(430.0, 505.0)
                note = "low-pressure"
            elif roll < 0.024:
                pressure = rng.uniform(705.0, 790.0)
                note = "high-pressure"
            elif roll < 0.030:
                pressure = rng.uniform(506.0, 519.0)
                note = "low-warning"
            elif roll < 0.036:
                pressure = rng.uniform(681.0, 704.0)
                note = "high-warning"
            writer.writerow(
                [
                    ts.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    vehicle,
                    f"{pressure:.2f}",
                    note,
                ]
            )
            ts += timedelta(seconds=step_seconds)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--output",
        type=Path,
        default=Path(__file__).resolve().parent.parent / "app" / "data" / "brake_tests.csv",
    )
    parser.add_argument("--rows", type=int, default=30000)
    parser.add_argument("--seed", type=int, default=20260101)
    parser.add_argument(
        "--start",
        default="2025-01-01T00:00:00+00:00",
        help="ISO-8601 timestamp of the first record",
    )
    parser.add_argument("--step", type=int, default=90, help="seconds between records")
    args = parser.parse_args()
    start = datetime.fromisoformat(args.start).astimezone(timezone.utc)
    generate(args.output, args.rows, args.seed, start, args.step)
    print(f"wrote {args.rows} rows to {args.output}")


if __name__ == "__main__":
    main()
