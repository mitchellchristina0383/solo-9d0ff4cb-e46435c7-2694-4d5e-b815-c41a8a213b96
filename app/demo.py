"""Demo session: one shared archive reader plus the queries over it."""

from __future__ import annotations

import threading
from typing import Optional

from .archive import ArchiveReader
from .query import QueryManager


class Demo:
    """Mutable, process-wide demo state.

    The web UI is a single process (one gunicorn worker with threads), so all
    queries share one archive reader and therefore one physical read of the
    archive.
    """

    def __init__(self, data_path: str, queue_limit: int = 4096, delay_ms: float = 0.0):
        self.data_path = data_path
        self.queue_limit = queue_limit
        self._lock = threading.RLock()
        self._reader = ArchiveReader(
            data_path, queue_limit=queue_limit, delay=max(0.0, delay_ms) / 1000.0
        )
        self._manager = QueryManager(self._reader)
        self._reader.start()

    # -- queries ---------------------------------------------------------
    def start_query(self, vehicle: str, low: Optional[float], high: Optional[float]):
        with self._lock:
            return self._manager.start(vehicle, low, high)

    def cancel(self, run_id: str):
        with self._lock:
            return self._manager.cancel(run_id)

    def get(self, run_id: str):
        with self._lock:
            return self._manager.get(run_id)

    # -- settings --------------------------------------------------------
    def set_delay_ms(self, delay_ms: float) -> float:
        with self._lock:
            return self._reader.set_delay(max(0.0, delay_ms) / 1000.0) * 1000.0

    @property
    def delay_ms(self) -> float:
        return self._reader.delay * 1000.0

    # -- introspection ---------------------------------------------------
    def snapshot(self) -> dict:
        with self._lock:
            snap = self._manager.snapshot()
            snap["delay_ms"] = self._reader.delay * 1000.0
            return snap

    # -- reset -----------------------------------------------------------
    def reset(self) -> None:
        with self._lock:
            old_reader = self._reader
            delay = old_reader.delay
            self._reader = ArchiveReader(
                self.data_path, queue_limit=self.queue_limit, delay=delay
            )
            self._manager = QueryManager(self._reader)
            self._reader.start()
        # Close the old reader outside the demo lock; it stops its thread and
        # clears its subscriptions.
        old_reader.close()

    def close(self) -> None:
        with self._lock:
            reader = self._reader
        reader.close()
