"""Chunk-redundant shared reader: verified dual-disk scan with catch-up.

This is the fault-tolerant evolution of :class:`app.archive.ArchiveReader`.

* The shared reader walks the manifest's whole-row chunks in order.  Each chunk
  is acquired through a :class:`~app.chunk_store.ChunkStore` (original disk
  first, mirror fallback) and **only verified chunks are split into rows and
  broadcast**.  A chunk unavailable on both disks is recorded as missing and
  skipped; the scan continues.
* A query started mid-scan keeps the same catch-up + shared-broadcast protocol
  as the baseline reader: it replays the already-scanned prefix through its
  own chunk acquisitions (again verified with dual-disk failover and counted in
  the per-disk byte totals), then consumes the broadcast queue.  The bounded
  queue and rebase/backpressure rules are unchanged.
* The archive is never read whole: the largest buffered unit is one chunk
  (a few hundred whole rows).
"""

from __future__ import annotations

import threading
import time
import uuid
from collections import deque
from typing import List, Optional

from .archive import Record
from .chunk_store import Acquisition, Attempt, ChunkStore
from .manifest import Manifest
from .query import Query, QueryManager, QueryRun


def parse_chunk_records(acquisition: Acquisition) -> List[Record]:
    """Split a verified chunk payload into whole-row :class:`Record`s with
    exact absolute byte offsets."""
    data = acquisition.data
    base = acquisition.chunk.start
    records: List[Record] = []
    cursor = 0
    while True:
        nl = data.find(b"\n", cursor)
        if nl == -1:
            if cursor < len(data):
                line = data[cursor:]
                records.append(
                    Record(
                        text=line.decode("utf-8", errors="replace").rstrip("\r"),
                        offset=base + cursor,
                        end=base + len(data),
                    )
                )
            break
        line = data[cursor:nl]
        records.append(
            Record(
                text=line.decode("utf-8", errors="replace").rstrip("\r"),
                offset=base + cursor,
                end=base + nl + 1,
            )
        )
        cursor = nl + 1
    return records


def compact_chunk_status(entry: dict) -> dict:
    return {
        "index": entry["index"],
        "state": entry["state"],            # pending | served | recovered | missing
        "source": entry.get("source"),      # "A" | "B" | null
        "a_ok": entry.get("a_ok"),
        "b_ok": entry.get("b_ok"),
        "rows": entry.get("rows", 0),
    }


class RedundantSubscription:
    """Forward-only view of the chunk-redundant archive for one query."""

    _STOP = object()

    def __init__(self, reader: "RedundantArchiveReader", start: int, attach_offset: int):
        self.reader = reader
        self.manifest: Manifest = reader.manifest
        self.position = start
        self.attach_offset = attach_offset
        self._queue: "deque[object]" = deque()
        self._cond = reader.cond
        self._closed = False
        # Chunk-walk replay cursor.
        self._replay_chunk_idx = 0
        self._replay_records: List[Record] = []
        self._replay_pos = 0
        self.catch_up_rows = 0
        self.shared_rows = 0
        self.rebases = 0

    # -- lifecycle -------------------------------------------------------
    def close(self) -> None:
        with self._cond:
            if self._closed:
                return
            self._closed = True
            self._queue.clear()
            self.reader._unsubscribe_locked(self)
            self._cond.notify_all()

    def __iter__(self) -> "RedundantSubscription":
        return self

    def __next__(self) -> Record:
        with self._cond:
            if self._closed:
                raise StopIteration
            # Phase 1: replay the prefix the shared reader already emitted.
            if self.position < self.attach_offset:
                record = self._next_replay_record_locked()
                if record is not None:
                    return record
            # Phase 2: consume the broadcast queue.
            while not self._closed:
                if self._queue:
                    item = self._queue.popleft()
                    if item is self._STOP:
                        self._closed = True
                        raise StopIteration
                    assert isinstance(item, Record)
                    self.position = item.end
                    self.shared_rows += 1
                    self._cond.notify_all()
                    return item
                self._cond.wait()
            raise StopIteration

    def _next_replay_record_locked(self) -> Optional[Record]:
        """Yield the next prefix row, acquiring+verifying chunks on demand."""
        while True:
            if self._replay_pos < len(self._replay_records):
                record = self._replay_records[self._replay_pos]
                self._replay_pos += 1
                if record.end <= self.attach_offset:
                    self.position = record.end
                    self.catch_up_rows += 1
                    self.reader.replay_rows += 1
                    return record
                # This row starts at/after the attach boundary; it is delivered
                # by the broadcast phase instead.  Drop the replay buffer.
                self._replay_records = []
                self._replay_pos = 0
                self.position = self.attach_offset
                return None
            idx = self._replay_chunk_idx
            if idx >= len(self.manifest.chunks):
                self.position = self.attach_offset
                return None
            chunk = self.manifest.chunks[idx]
            self._replay_chunk_idx = idx + 1
            if chunk.start >= self.attach_offset:
                self.position = self.attach_offset
                return None
            acquisition = self.reader.store.acquire(chunk.index)
            if acquisition is None:
                # Dual-unavailable chunk in the replayed prefix: skip it.
                self.position = max(self.position, chunk.end)
                continue
            self._replay_records = parse_chunk_records(acquisition)
            self._replay_pos = 0

    # -- reader callbacks (lock held) ------------------------------------
    def _offer(self, record: Record) -> None:
        self._queue.append(record)

    def _offer_stop(self) -> None:
        self._queue.append(self._STOP)

    def is_ready(self) -> bool:
        return not self._closed and len(self._queue) < self.reader.queue_limit

    def in_catch_up(self) -> bool:
        return not self._closed and self.position < self.attach_offset

    def _rebase_locked(self, new_target: int) -> None:
        """Move the replay target forward and drop queued broadcasts."""
        if self._closed or self.position >= self.attach_offset:
            return
        self._queue.clear()
        self.attach_offset = new_target
        self.rebases += 1
        self.reader.rebases += 1

    def stats(self) -> dict:
        with self.reader.lock:
            return {
                "position": self.position,
                "attach_offset": self.attach_offset,
                "catch_up_rows": self.catch_up_rows,
                "shared_rows": self.shared_rows,
                "rebases": self.rebases,
                "queued": len(self._queue),
                "closed": self._closed,
            }


class RedundantArchiveReader:
    """Single chunk-wise forward scan with dual-disk verification."""

    def __init__(
        self,
        manifest: Manifest,
        store: ChunkStore,
        queue_limit: int = 4096,
        delay: float = 0.0,
        pristine_path: Optional[str] = None,
    ):
        self.manifest = manifest
        self.store = store
        self.pristine_path = pristine_path or manifest.source
        self.queue_limit = max(1, int(queue_limit))
        self._delay = min(5.0, max(0.0, float(delay)))
        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self._position = manifest.data_start
        self._next_chunk = 0
        self._eof = False
        self._running = False
        self._thread: Optional[threading.Thread] = None
        self._subs: List[RedundantSubscription] = []

        # Counters kept compatible with the baseline reader/UI/tests.
        self.physical_rows = 0
        self.replay_rows = 0
        self.broadcast_rows = 0
        self.rebases = 0
        self.chunks_served = 0
        self.chunks_recovered = 0
        self.chunks_missing = 0

        # Canonical per-chunk scan status (compact, JSON-serializable).
        self.chunk_status: List[dict] = [
            {
                "index": c.index,
                "state": "pending",
                "source": None,
                "a_ok": None,
                "b_ok": None,
                "rows": c.rows,
                "vehicles": list(c.vehicles),
                "start": c.start,
                "end": c.end,
                "sha256": c.sha256,
            }
            for c in manifest.chunks
        ]
        self.missing_chunks: List[dict] = []

    # -- lifecycle -------------------------------------------------------
    def start(self) -> None:
        with self.lock:
            if self._thread is not None and self._thread.is_alive():
                return
            self._running = True
            self._thread = threading.Thread(
                target=self._reader_loop, name="redundant-archive-reader", daemon=True
            )
            self._thread.start()

    def close(self) -> None:
        with self.lock:
            self._running = False
            self.cond.notify_all()
            for sub in list(self._subs):
                sub._closed = True
                sub._queue.clear()
            self._subs.clear()
            thread = self._thread
            self._thread = None
        if thread is not None and thread.is_alive():
            thread.join(timeout=2.0)

    # -- configuration ---------------------------------------------------
    @property
    def delay(self) -> float:
        with self.lock:
            return self._delay

    def set_delay(self, seconds: float) -> float:
        with self.lock:
            self._delay = min(5.0, max(0.0, float(seconds)))
            self.cond.notify_all()
            return self._delay

    @property
    def position(self) -> int:
        with self.lock:
            return self._position

    def subscribe(self) -> RedundantSubscription:
        self.start()
        with self.lock:
            attach = self._position
            sub = RedundantSubscription(self, self.manifest.data_start, attach)
            self._subs.append(sub)
            if self._eof:
                sub._offer_stop()
            self.cond.notify_all()
            return sub

    def _unsubscribe_locked(self, sub: RedundantSubscription) -> None:
        if sub in self._subs:
            self._subs.remove(sub)
        self.cond.notify_all()

    # -- reader thread ---------------------------------------------------
    def _reader_loop(self) -> None:
        while True:
            with self.lock:
                if not self._running:
                    return
                if not self._subs:
                    self.cond.wait()
                    continue
                if self._eof:
                    self.cond.wait(0.5)
                    continue
                idx = self._next_chunk
                if idx >= len(self.manifest.chunks):
                    self._eof = True
                    self._position = self.manifest.size
                    for sub in self._subs:
                        sub._offer_stop()
                    self.cond.notify_all()
                    continue
            # Disk I/O + verification happens without the reader lock so a
            # slow mirror read does not block subscription bookkeeping.
            acquisition, failed_attempts = self.store.acquire_with_attempts(idx)
            with self.lock:
                if not self._running:
                    return
                self._next_chunk = idx + 1
                entry = self.chunk_status[idx]
                if acquisition is None:
                    self._mark_missing_locked(idx, entry, failed_attempts)
                    self.cond.notify_all()
                    continue
                records = parse_chunk_records(acquisition)
                self._mark_verified_locked(acquisition, entry)
            for record in records:
                if not self._running:
                    return
                self._emit_one(record)

    def _mark_verified_locked(self, acquisition: Acquisition, entry: dict) -> None:
        attempts = acquisition.attempts
        first = attempts[0] if attempts else None
        recovered = (
            acquisition.source_disk != first.disk_id
            if first is not None
            else False
        )
        entry["state"] = "recovered" if recovered else "served"
        entry["source"] = acquisition.source_disk
        for attempt in attempts:
            if attempt.disk_id == "A":
                entry["a_ok"] = attempt.ok
            elif attempt.disk_id == "B":
                entry["b_ok"] = attempt.ok
        if recovered:
            self.chunks_recovered += 1
        else:
            self.chunks_served += 1

    def _mark_missing_locked(
        self, idx: int, entry: dict, attempts: List[Attempt]
    ) -> None:
        entry["state"] = "missing"
        entry["source"] = None
        entry["a_ok"] = False
        entry["b_ok"] = False
        self.chunks_missing += 1
        chunk = self.manifest.chunks[idx]
        self._position = chunk.end
        self.missing_chunks.append(
            {
                "index": chunk.index,
                "start": chunk.start,
                "end": chunk.end,
                "length": chunk.length,
                "sha256": chunk.sha256,
                "rows": chunk.rows,
                "vehicles": list(chunk.vehicles),
                "attempts": [a.to_dict() for a in attempts],
            }
        )

    def _emit_one(self, record: Record) -> None:
        while self._running:
            delay = 0.0
            with self.lock:
                if not self._running:
                    return
                live = [s for s in self._subs if not s._closed]
                if not live:
                    self.cond.wait(0.05)
                    continue
                if not all(s.is_ready() for s in live):
                    for sub in live:
                        if not sub.is_ready() and sub.in_catch_up():
                            sub._rebase_locked(self._position)
                    if not all(s.is_ready() for s in live):
                        self.cond.wait(0.05)
                        continue
                delay = self._delay
            if delay:
                threading.Event().wait(delay)
            with self.lock:
                if not self._running:
                    return
                live = [s for s in self._subs if not s._closed]
                if not live:
                    continue
                if not all(s.is_ready() for s in live):
                    for sub in live:
                        if not sub.is_ready() and sub.in_catch_up():
                            sub._rebase_locked(self._position)
                    if not all(s.is_ready() for s in live):
                        self.cond.wait(0.05)
                        continue
                self._position = record.end
                self.physical_rows += 1
                self.broadcast_rows += 1
                for sub in live:
                    sub._offer(record)
                self.cond.notify_all()
                return

    # -- introspection ---------------------------------------------------
    def missing_chunks_snapshot(self) -> List[dict]:
        with self.lock:
            return [dict(m) for m in self.missing_chunks]

    def stats(self) -> dict:
        with self.lock:
            return {
                "path": self.pristine_path,
                "name": self.manifest.source,
                "size_bytes": self.manifest.size,
                "data_start": self.manifest.data_start,
                "cursor_bytes": self._position,
                "eof": self._eof,
                "open": True,
                "physical_rows": self.physical_rows,
                "replay_rows": self.replay_rows,
                "broadcast_rows": self.broadcast_rows,
                "rebases": self.rebases,
                "queue_limit": self.queue_limit,
                "queued_total": sum(len(s._queue) for s in self._subs if not s._closed),
                "subscriptions": len([s for s in self._subs if not s._closed]),
                "delay_seconds": self._delay,
                "chunks_total": len(self.manifest.chunks),
                "chunks_served": self.chunks_served,
                "chunks_recovered": self.chunks_recovered,
                "chunks_missing": self.chunks_missing,
                "chunk_status": [compact_chunk_status(e) for e in self.chunk_status],
                "missing_chunks": [dict(m) for m in self.missing_chunks],
            }


class RedundantQueryRun(QueryRun):
    """A query whose result carries redundancy-completeness annotation."""

    def __init__(self, run_id: str, query: Query, sub: RedundantSubscription,
                 added_at: float, reader: "RedundantArchiveReader"):
        super().__init__(run_id, query, sub, added_at)
        self._reader = reader

    def missing_chunks_for_vehicle(self) -> List[dict]:
        """Dual-unavailable chunks whose manifest vehicle set contains this
        run's vehicle (the records this query cannot account for)."""
        return [
            chunk
            for chunk in self._reader.missing_chunks_snapshot()
            if self.query.vehicle in chunk["vehicles"]
        ]

    def to_dict(self) -> dict:
        data = super().to_dict()
        missing = self.missing_chunks_for_vehicle()
        data["complete"] = not missing
        data["incomplete"] = bool(missing)
        data["missing_chunk_count"] = len(missing)
        data["missing_chunks"] = missing
        return data


class RedundantQueryManager(QueryManager):
    """QueryManager over a :class:`RedundantArchiveReader`."""

    def start(self, vehicle: str, low: Optional[float], high: Optional[float]) -> RedundantQueryRun:
        query = Query(vehicle, low, high)
        sub = self.reader.subscribe()
        run = RedundantQueryRun(
            uuid.uuid4().hex[:12], query, sub, time.time(), self.reader
        )
        with self._lock:
            self._runs[run.run_id] = run
            self._order.append(run.run_id)
        threading.Thread(
            target=self._run_query,
            args=(run,),
            name=f"redundant-query-{run.run_id}",
            daemon=True,
        ).start()
        return run
