"""A catching-up subscription must never stall the original scan.

The late query's replay queue may fill up while it is still walking the
prefix.  The reader then extends that subscription's replay target rather
than waiting for it, so the first query keeps advancing, and the late query
still sees every row exactly once (via replay or broadcast).
"""

from __future__ import annotations

import time

from app.archive import ArchiveReader
from tests.conftest import naive_query, write_archive


def test_catch_up_overflow_does_not_stall_primary(tmp_path):
    path = tmp_path / "archive.csv"
    rows = write_archive(path, rows=600, seed=21)
    # Tiny queue: the late query's catch-up phase will overflow it quickly.
    reader = ArchiveReader(str(path), queue_limit=4, delay=0.002)
    try:
        late_holder = {}

        first = reader.subscribe()
        time.sleep(0.2)

        # Start a late subscription but do not consume it immediately; the
        # reader will broadcast into its tiny queue while it catches up.
        late = reader.subscribe()
        late_holder["sub"] = late
        time.sleep(0.2)

        first_texts = [r.text for r in first]
        assert len(first_texts) == len(rows)

        late_texts = [r.text for r in late]
        assert late_texts == first_texts
        stats = reader.stats()
        assert stats["physical_rows"] == len(rows)
        assert stats["rebases"] > 0
        # Every row reached the late query exactly once.
        assert len(late_texts) == len(rows)
        assert late.catch_up_rows + late.shared_rows == len(rows)
    finally:
        reader.close()


def test_queries_still_exact_with_tiny_queue(tmp_path):
    from app.query import QueryManager

    path = tmp_path / "archive.csv"
    rows = write_archive(path, rows=500, seed=22)
    reader = ArchiveReader(str(path), queue_limit=4, delay=0.001)
    manager = QueryManager(reader)
    try:
        a = manager.start("A-1", 480.0, 720.0)
        time.sleep(0.1)
        b = manager.start("B-2", 480.0, 720.0)
        deadline = time.time() + 40
        while time.time() < deadline and not (a.done and b.done):
            time.sleep(0.02)
        assert a.done and b.done
        assert a.count == len(naive_query(rows, "A-1", 480.0, 720.0))
        assert b.count == len(naive_query(rows, "B-2", 480.0, 720.0))
    finally:
        reader.close()
