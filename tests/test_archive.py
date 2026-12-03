"""Unit tests for the shared archive reader."""

from __future__ import annotations

import time

from app.archive import ArchiveReader
from tests.conftest import naive_query, raw_line


def wait_until(predicate, timeout=10.0, interval=0.01):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if predicate():
            return True
        time.sleep(interval)
    raise AssertionError("condition not met before timeout")


def read_all(sub):
    return [record.text for record in sub]


def test_single_scan_reads_each_row_once(archive_path):
    path, rows = archive_path
    reader = ArchiveReader(str(path), delay=0.0)
    try:
        sub = reader.subscribe()
        texts = read_all(sub)
        assert len(texts) == len(rows)
        stats = reader.stats()
        assert stats["physical_rows"] == len(rows)
        assert stats["replay_rows"] == 0
        # No second query, so every row was broadcast once.
        assert stats["broadcast_rows"] == len(rows)
        assert texts[0].split(",")[0] == rows[0][0]
        assert texts[-1].split(",")[0] == rows[-1][0]
    finally:
        reader.close()


def test_second_scan_catches_up_then_shares(archive_path):
    path, rows = archive_path
    reader = ArchiveReader(str(path), delay=0.002)
    try:
        first = reader.subscribe()
        time.sleep(0.15)  # let the reader get some distance
        attach = reader.position
        second = reader.subscribe()
        assert second.attach_offset == attach
        assert attach > reader.stats()["data_start"]

        first_texts = read_all(first)
        second_texts = read_all(second)
        assert first_texts == second_texts
        assert second.catch_up_rows > 0
        assert second.shared_rows > 0
        stats = reader.stats()
        # The shared read is physical once; the second query only re-reads
        # the prefix it missed.
        assert stats["physical_rows"] == len(rows)
        assert stats["replay_rows"] == second.catch_up_rows
    finally:
        reader.close()


def test_cancel_first_does_not_affect_second(archive_path):
    path, rows = archive_path
    reader = ArchiveReader(str(path), delay=0.002)
    try:
        first = reader.subscribe()
        time.sleep(0.15)
        second = reader.subscribe()
        time.sleep(0.05)
        first.close()
        second_texts = read_all(second)
        assert second_texts == [raw_line(r) for r in rows]
        stats = reader.stats()
        assert stats["physical_rows"] == len(rows)
        assert stats["subscriptions"] == 0
    finally:
        reader.close()


def test_cancel_second_does_not_affect_first(archive_path):
    path, rows = archive_path
    reader = ArchiveReader(str(path), delay=0.002)
    try:
        first = reader.subscribe()
        time.sleep(0.15)
        second = reader.subscribe()
        time.sleep(0.05)
        second.close()
        first_texts = read_all(first)
        assert len(first_texts) == len(rows)
        assert reader.stats()["physical_rows"] == len(rows)
    finally:
        reader.close()


def test_reader_pauses_without_subscriptions(archive_path):
    path, rows = archive_path
    reader = ArchiveReader(str(path), delay=0.0)
    try:
        reader.start()
        time.sleep(0.2)
        assert reader.stats()["physical_rows"] == 0
        sub = reader.subscribe()
        read_all(sub)
        assert reader.stats()["physical_rows"] == len(rows)
    finally:
        reader.close()


def test_queries_match_reference(archive_path):
    from app.query import QueryManager

    path, rows = archive_path
    reader = ArchiveReader(str(path), delay=0.001)
    manager = QueryManager(reader)
    try:
        a = manager.start("A-1", 500.0, 700.0)
        time.sleep(0.1)
        b = manager.start("B-2", None, 550.0)
        wait_until(lambda: a.done and b.done, timeout=20)

        expected_a = naive_query(rows, "A-1", 500.0, 700.0)
        expected_b = naive_query(rows, "B-2", None, 550.0)
        assert a.count == len(expected_a)
        assert b.count == len(expected_b)
        assert [e["timestamp"] for e in a.earliest] == [x[0] for x in expected_a[:20]]
        assert [e["timestamp"] for e in b.earliest] == [x[0] for x in expected_b[:20]]
        assert len(a.earliest) == min(20, len(expected_a))
    finally:
        reader.close()


def test_cancelled_query_stops_and_other_completes(archive_path):
    from app.query import QueryManager

    path, rows = archive_path
    reader = ArchiveReader(str(path), delay=0.004)
    manager = QueryManager(reader)
    try:
        a = manager.start("A-1", 500.0, 700.0)
        time.sleep(0.1)
        b = manager.start("B-2", 500.0, 700.0)
        time.sleep(0.05)
        manager.cancel(b.run_id)
        wait_until(lambda: a.done, timeout=30)
        assert b.cancelled
        assert b.finished_at is not None
        assert not a.cancelled and not a.error
        assert a.count == len(naive_query(rows, "A-1", 500.0, 700.0))
        # B's scan was closed; A still consumed every row.
        assert a.sub.stats()["shared_rows"] + a.sub.stats()["catch_up_rows"] == len(rows)
    finally:
        reader.close()


def test_late_query_after_eof_gets_all_rows(archive_path):
    path, rows = archive_path
    reader = ArchiveReader(str(path), delay=0.0)
    try:
        first = reader.subscribe()
        read_all(first)
        # The reader has reached EOF; a later subscription must still replay
        # the whole prefix.
        late = reader.subscribe()
        late_texts = read_all(late)
        assert len(late_texts) == len(rows)
        assert late.catch_up_rows == len(rows)
    finally:
        reader.close()


def test_queue_backpressure_bounds_memory(archive_path):
    path, rows = archive_path
    reader = ArchiveReader(str(path), queue_limit=8, delay=0.0)
    try:
        slow = reader.subscribe()  # never consumed during the first phase
        time.sleep(0.3)
        # The reader must not run away: the queue stays at the limit.
        queued = slow.stats()["queued"]
        assert queued <= 8
        assert reader.stats()["physical_rows"] <= 9
    finally:
        reader.close()
