"""Read-only, time-ordered brake-test archive with one shared physical read.

The archive is a single CSV file and is never loaded into memory.

One background ``ArchiveReader`` walks the file forward from the first data
row at its own (optionally slowed) pace.  Each query holds a ``Subscription``:

* The reader reads every record exactly once and broadcasts it to every active
  subscription (bounded per-subscriber queue; the reader pauses while no
  subscriber exists and applies backpressure when a queue is full).
* A query started in the middle of the scan first *catches up*: it streams the
  prefix the reader has already consumed from its own read-only file handle,
  one record at a time.  It then consumes the broadcast queue, so every record
  still ahead of the reader is physically read only once and shared with the
  first query.
* Cancelling a query removes only its subscription and closes only its own
  file handle.  The reader and the other subscriptions continue unaffected.
* The archive is never written to.
"""

from __future__ import annotations

import os
import threading
from collections import deque
from dataclasses import dataclass
from typing import Iterator, List, Optional


@dataclass(frozen=True)
class Record:
    """One data row plus the absolute byte range it occupies."""

    text: str
    offset: int
    end: int


class Subscription:
    """A query's forward-only view of the archive.

    Consume it from a single thread.  On creation it snapshots the reader's
    current position as ``attach_offset``; ``__next__`` first yields the
    records in ``[data_start, attach_offset)`` and then the records the reader
    broadcasts from that point on.
    """

    _STOP = object()

    def __init__(self, archive: "ArchiveReader", start: int, attach_offset: int):
        self.archive = archive
        self.position = start
        self.attach_offset = attach_offset
        self._queue: "deque[object]" = deque()
        self._cond = archive.cond
        self._closed = False
        self._replay_fp = open(archive.path, "rb", buffering=0)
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
            self.archive._unsubscribe_locked(self)
            self._cond.notify_all()
        try:
            self._replay_fp.close()
        except OSError:
            pass

    def __iter__(self) -> Iterator[Record]:
        return self

    def __next__(self) -> Record:
        with self._cond:
            if self._closed:
                raise StopIteration
            # Phase 1: replay the prefix the shared reader already consumed.
            if self.position < self.attach_offset:
                record = self.archive._read_row_at(self._replay_fp, self.position)
                if record is None or record.offset >= self.attach_offset:
                    self.position = self.attach_offset
                else:
                    self.position = record.end
                    self.catch_up_rows += 1
                    return record
            # Phase 2: consume the broadcast queue.
            while not self._closed:
                if self._queue:
                    item = self._queue.popleft()
                    if item is Subscription._STOP:
                        self._closed = True
                        raise StopIteration
                    record = item
                    assert isinstance(record, Record)
                    self.position = record.end
                    self.shared_rows += 1
                    self._cond.notify_all()
                    return record
                self._cond.wait()
            raise StopIteration

    # -- called by the reader with the lock held -------------------------
    def _offer(self, record: Record) -> None:
        self._queue.append(record)

    def _offer_stop(self) -> None:
        self._queue.append(Subscription._STOP)

    def is_ready(self) -> bool:
        """Whether this subscription can accept another record now."""
        return not self._closed and len(self._queue) < self.archive.queue_limit

    def in_catch_up(self) -> bool:
        return not self._closed and self.position < self.attach_offset

    def _rebase_locked(self, new_target: int) -> None:
        """Move the replay target forward and drop queued broadcasts.

        Called by the reader only while this subscription is still replaying
        its prefix and its queue is full.  Dropping the queued suffix and
        extending the prefix keeps the stream ordered and lets the reader keep
        advancing without waiting; the dropped rows are replayed from this
        subscription's own read-only handle.
        """
        if self._closed or self.position >= self.attach_offset:
            return
        self._queue.clear()
        self.attach_offset = new_target
        self.rebases += 1
        self.archive.rebases += 1

    def stats(self) -> dict:
        with self.archive.lock:
            return {
                "position": self.position,
                "attach_offset": self.attach_offset,
                "catch_up_rows": self.catch_up_rows,
                "shared_rows": self.shared_rows,
                "rebases": self.rebases,
                "queued": len(self._queue),
                "closed": self._closed,
            }


class ArchiveReader:
    """Single forward reader of the CSV archive, broadcasting to queries."""

    def __init__(self, path: str, queue_limit: int = 4096, delay: float = 0.0):
        self.path = os.path.abspath(path)
        self.queue_limit = max(1, int(queue_limit))
        self._delay = min(5.0, max(0.0, float(delay)))
        self.lock = threading.RLock()
        self.cond = threading.Condition(self.lock)
        self._data_start = 0
        self._size = 0
        self._position = 0
        self._eof = False
        self._fp = None
        self._subs: List[Subscription] = []
        self._running = False
        self._thread: Optional[threading.Thread] = None

        # Counters shown in the UI / asserted by tests.
        self.physical_rows = 0      # data rows read by the shared reader
        self.replay_rows = 0        # rows re-read by catching-up subscriptions
        self.broadcast_rows = 0     # rows broadcast to the subscriptions
        self.rebases = 0            # catch-up overflows that moved the target

    # -- lifecycle -------------------------------------------------------
    def open(self) -> None:
        with self.lock:
            if self._fp is not None:
                return
            fp = open(self.path, "rb", buffering=0)
            size = os.fstat(fp.fileno()).st_size
            fp.seek(0)
            first = fp.readline()
            header = len(first) if first.startswith(b"timestamp,") else 0
            self._fp = fp
            self._size = size
            self._data_start = header
            self._position = header
            self._eof = False
            self._subs.clear()
            self.physical_rows = 0
            self.replay_rows = 0
            self.broadcast_rows = 0
            self.rebases = 0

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
        with self.lock:
            if self._fp is not None:
                self._fp.close()
                self._fp = None

    def start(self) -> None:
        with self.lock:
            if self._fp is None:
                self.open()
            if self._thread is not None and self._thread.is_alive():
                return
            self._running = True
            self._thread = threading.Thread(
                target=self._reader_loop, name="archive-reader", daemon=True
            )
            self._thread.start()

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

    def subscribe(self) -> Subscription:
        """Subscribe a new query at the reader's current position."""
        self.start()
        with self.lock:
            attach = self._position
            sub = Subscription(self, self._data_start, attach)
            self._subs.append(sub)
            if self._eof:
                # Nothing will be broadcast any more; let the catch-up phase
                # finish and then stop cleanly.
                sub._offer_stop()
            self.cond.notify_all()
            return sub

    def _unsubscribe_locked(self, sub: Subscription) -> None:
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
                delay = self._delay
            if delay:
                # Sleep outside the lock so queries can be added or cancelled
                # while the sample scan is deliberately slow.
                threading.Event().wait(delay)
            with self.lock:
                if not self._running:
                    return
                live = [s for s in self._subs if not s._closed]
                if not live or self._eof:
                    continue
                if not all(s.is_ready() for s in live):
                    # A subscription that is still replaying its prefix may
                    # have filled its queue.  Extend its replay target instead
                    # of waiting, so the original scan keeps advancing.  A
                    # subscription that has caught up (a genuinely slow
                    # consumer) applies backpressure.
                    for sub in live:
                        if not sub.is_ready() and sub.in_catch_up():
                            sub._rebase_locked(self._position)
                    if not all(s.is_ready() for s in live):
                        self.cond.wait(0.05)
                        continue
                record = self._read_next_locked()
                if record is None:
                    self._eof = True
                    for sub in live:
                        sub._offer_stop()
                    self.cond.notify_all()
                    continue
                for sub in live:
                    sub._offer(record)
                self.broadcast_rows += 1
                self.cond.notify_all()

    def _read_next_locked(self) -> Optional[Record]:
        assert self._fp is not None
        if self._position >= self._size:
            return None
        self._fp.seek(self._position)
        chunk = self._fp.readline()
        if not chunk:
            return None
        record = Record(
            chunk.decode("utf-8").rstrip("\r\n"),
            self._position,
            self._position + len(chunk),
        )
        self._position = record.end
        self.physical_rows += 1
        return record

    def _read_row_at(self, fp, pos: int) -> Optional[Record]:
        with self.lock:
            if pos >= self._size:
                return None
            fp.seek(pos)
            chunk = fp.readline()
            if not chunk:
                return None
            self.replay_rows += 1
            return Record(
                chunk.decode("utf-8").rstrip("\r\n"), pos, pos + len(chunk)
            )

    # -- introspection ---------------------------------------------------
    def stats(self) -> dict:
        with self.lock:
            return {
                "path": self.path,
                "name": os.path.basename(self.path),
                "size_bytes": self._size,
                "data_start": self._data_start,
                "cursor_bytes": self._position,
                "eof": self._eof,
                "physical_rows": self.physical_rows,
                "replay_rows": self.replay_rows,
                "broadcast_rows": self.broadcast_rows,
                "rebases": self.rebases,
                "queue_limit": self.queue_limit,
                "queued_total": sum(
                    len(s._queue) for s in self._subs if not s._closed
                ),
                "subscriptions": len([s for s in self._subs if not s._closed]),
                "delay_seconds": self._delay,
                "open": self._fp is not None,
            }
