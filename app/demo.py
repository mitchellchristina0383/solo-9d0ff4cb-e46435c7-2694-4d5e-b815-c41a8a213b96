"""Process-wide demo state for the two-disk brake archive.

One :class:`Demo` owns, for the current reset scenario:

* the pre-generated :class:`~app.manifest.Manifest` (from the intact CSV),
* a :class:`~app.scenario.ScenarioRuntime` that materialises the original-disk
  and mirror copies with the chosen deterministic faults,
* a :class:`~app.chunk_store.ChunkStore` with per-disk byte accounting,
* one shared :class:`~app.redundant.RedundantArchiveReader` broadcasting
  verified chunks/rows to all queries,
* a :class:`~app.redundant.RedundantQueryManager` running the queries.

The web UI is one gunicorn worker with threads, so all queries share the same
reader and the same physical chunk scan.  Resetting replaces the whole stack
and rebuilds the two disk copies for the selected fault sample.
"""

from __future__ import annotations

import os
import tempfile
import threading
from typing import Optional

from .manifest import DEFAULT_CHUNK_ROWS, Manifest, build_manifest
from .redundant import RedundantArchiveReader, RedundantQueryManager
from .scenario import (
    DEFAULT_SCENARIO,
    SCENARIOS,
    ScenarioRuntime,
    normalize_scenario,
)
from .chunk_store import ChunkStore


class Demo:
    def __init__(
        self,
        data_path: str,
        queue_limit: int = 4096,
        delay_ms: float = 0.0,
        manifest_path: Optional[str] = None,
        runtime_dir: Optional[str] = None,
        default_scenario: str = DEFAULT_SCENARIO,
        chunk_rows: int = DEFAULT_CHUNK_ROWS,
    ):
        self.data_path = os.path.abspath(data_path)
        self.queue_limit = queue_limit
        self._delay_ms = max(0.0, float(delay_ms))
        self.chunk_rows = chunk_rows
        self.default_scenario = normalize_scenario(default_scenario)
        self._lock = threading.RLock()

        self._manifest = self._load_manifest(manifest_path)
        self._owns_runtime = runtime_dir is None
        self._runtime_dir = self._resolve_runtime_dir(runtime_dir)
        self._runtime = ScenarioRuntime(self._runtime_dir, self.data_path, self._manifest)

        self._store: Optional[ChunkStore] = None
        self._reader: Optional[RedundantArchiveReader] = None
        self._manager: Optional[RedundantQueryManager] = None
        self._layout = None
        self._scenario: Optional[str] = None
        self._build_locked(self.default_scenario)

    # -- manifest --------------------------------------------------------
    def _load_manifest(self, manifest_path: Optional[str]) -> Manifest:
        candidates = []
        if manifest_path:
            candidates.append(manifest_path)
        derived = os.path.splitext(self.data_path)[0] + ".manifest.json"
        candidates.append(derived)
        for path in candidates:
            if path and os.path.isfile(path):
                return Manifest.load_json(path)
        # Ad-hoc archives (tests): build the manifest in memory by streaming.
        return build_manifest(self.data_path, chunk_rows=self.chunk_rows)

    @staticmethod
    def _resolve_runtime_dir(runtime_dir: Optional[str]) -> str:
        """Use the configured runtime root, or a private temp directory.

        If the configured path cannot be created (e.g. a read-only location
        despite the compose tmpfs), fall back to a fresh ``mkdtemp`` under
        the system temp directory rather than failing startup.
        """
        if runtime_dir:
            try:
                os.makedirs(runtime_dir, exist_ok=True)
                return runtime_dir
            except OSError:
                pass
        return tempfile.mkdtemp(prefix="brake-dual-runtime-")

    @property
    def manifest(self) -> Manifest:
        return self._manifest

    # -- stack construction / reset ------------------------------------
    def _build_locked(self, scenario: str) -> None:
        layout = self._runtime.prepare(scenario)
        store = ChunkStore(self._manifest, layout.disk_tuples())
        reader = RedundantArchiveReader(
            self._manifest,
            store,
            queue_limit=self.queue_limit,
            delay=self._delay_ms / 1000.0,
            pristine_path=self.data_path,
        )
        manager = RedundantQueryManager(reader)
        self._layout = layout
        self._store = store
        self._reader = reader
        self._manager = manager
        self._scenario = scenario
        reader.start()

    def reset(self, scenario: Optional[str] = None) -> dict:
        """Rebuild the two disk copies and restart the shared scan."""
        with self._lock:
            chosen = normalize_scenario(
                scenario or self._scenario or self.default_scenario
            )
            old_reader = self._reader
            old_store = self._store
            self._build_locked(chosen)
            snap = self.snapshot()
        # Tear down the old thread/fds outside the demo lock.
        if old_reader is not None:
            old_reader.close()
        if old_store is not None:
            old_store.close()
        return snap

    # -- queries ---------------------------------------------------------
    def start_query(self, vehicle: str, low: Optional[float], high: Optional[float]):
        with self._lock:
            assert self._manager is not None
            return self._manager.start(vehicle, low, high)

    def cancel(self, run_id: str):
        with self._lock:
            assert self._manager is not None
            return self._manager.cancel(run_id)

    def get(self, run_id: str):
        with self._lock:
            assert self._manager is not None
            return self._manager.get(run_id)

    # -- settings --------------------------------------------------------
    def set_delay_ms(self, delay_ms: float) -> float:
        with self._lock:
            self._delay_ms = max(0.0, float(delay_ms))
            assert self._reader is not None
            return self._reader.set_delay(self._delay_ms / 1000.0) * 1000.0

    @property
    def delay_ms(self) -> float:
        with self._lock:
            assert self._reader is not None
            return self._reader.delay * 1000.0

    @property
    def scenario(self) -> str:
        with self._lock:
            return self._scenario or self.default_scenario

    # -- introspection ---------------------------------------------------
    def manifest_dict(self) -> dict:
        return self._manifest.to_dict()

    def redundancy_dict(self) -> dict:
        with self._lock:
            assert self._store is not None and self._reader is not None
            layout = self._layout
            return {
                "scenario": self._scenario,
                "scenario_choices": list(SCENARIOS),
                "plan": layout.plan.to_dict() if layout and layout.plan else None,
                "runtime_dir": str(self._runtime_dir),
                "disks": self._store.disk_stats_list(),
                "totals": self._store.totals(),
                "missing_chunks": self._reader.missing_chunks_snapshot(),
                "chunks_total": len(self._manifest.chunks),
                "manifest_source": self._manifest.source,
                "manifest_source_sha256": self._manifest.source_sha256,
                "manifest_chunk_rows": self._manifest.chunk_rows,
            }

    def snapshot(self) -> dict:
        with self._lock:
            assert self._manager is not None and self._reader is not None and self._store is not None
            snap = self._manager.snapshot()
            snap["delay_ms"] = self._reader.delay * 1000.0
            snap["scenario"] = self._scenario
            snap["default_scenario"] = self.default_scenario
            redundancy = self.redundancy_dict()
            snap["redundancy"] = redundancy
            # Convenience aliases on the archive block for API consumers.
            snap["archive"]["disk_bytes_read"] = {
                d["id"]: d["bytes_read"] for d in redundancy["disks"]
            }
            snap["archive"]["disk_stats"] = redundancy["disks"]
            snap["manifest"] = {
                "source": self._manifest.source,
                "chunk_count": len(self._manifest.chunks),
                "chunk_rows": self._manifest.chunk_rows,
                "size": self._manifest.size,
                "source_sha256": self._manifest.source_sha256,
                "vehicles": list(self._manifest.all_vehicles()),
            }
            return snap

    def close(self) -> None:
        with self._lock:
            reader = self._reader
            store = self._store
        if reader is not None:
            reader.close()
        if store is not None:
            store.close()
