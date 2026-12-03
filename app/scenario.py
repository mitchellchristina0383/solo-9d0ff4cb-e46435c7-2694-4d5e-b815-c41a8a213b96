"""Deterministic fault samples for the two-disk brake archive demo.

The runtime never modifies the shipped read-only CSV (the intact master).
For each web reset it materialises two copies under a writable runtime root
(``/tmp`` in the read-only container) and injects deterministic, in-place
byte corruption at whole chunks described by the manifest:

* ``healthy``   – both copies are pristine (control sample).
* ``staggered`` – disk A (原盘) loses one chunk and disk B (镜像) loses a
                  *different* chunk, so every chunk is recoverable from at
                  least one disk.
* ``same``      – both disks lose the *same* chunk; that chunk is unavailable
                  on both copies and the queries whose vehicle ids appear in
                  it are reported incomplete.

Corruption is an in-place byte flip inside the chunk's registered byte range:
file sizes and offsets stay valid, but the chunk SHA-256 no longer matches.
The chunk is therefore rejected by verification and the mirror is consulted.
"""

from __future__ import annotations

import os
import shutil
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

from .manifest import ChunkInfo, Manifest

SCENARIOS = ("healthy", "staggered", "same")
DEFAULT_SCENARIO = "staggered"

_SCENARIO_ALIASES = {
    "healthy": "healthy", "none": "healthy", "off": "healthy", "ok": "healthy",
    "good": "healthy", "intact": "healthy", "normal": "healthy",
    "完好": "healthy", "完好对照": "healthy", "正常": "healthy", "无损坏": "healthy",
    "staggered": "staggered", "stagger": "staggered", "split": "staggered",
    "alternate": "staggered", "alternating": "staggered", "offset": "staggered",
    "错开": "staggered", "错开损坏": "staggered", "两盘错开损坏": "staggered",
    "错开损坏样例": "staggered",
    "same": "same", "same-chunk": "same", "same_chunk": "same",
    "samechunk": "same", "identical": "same", "both": "same", "shared": "same",
    "同块": "same", "同块损坏": "same", "两盘同块损坏": "same", "同块损坏样例": "same",
}

DISK_A = "A"
DISK_B = "B"
DISK_LABELS = {DISK_A: "原盘", DISK_B: "镜像"}
DISK_DIRNAMES = {DISK_A: "disk-original", DISK_B: "disk-mirror"}


@dataclass(frozen=True)
class FaultTarget:
    disk_id: str
    chunk_index: int
    start: int
    end: int
    sha256: str
    vehicles: Tuple[str, ...]
    mutated_offset: int
    original_byte: int
    corrupted_byte: int

    def to_dict(self) -> dict:
        return {
            "disk": self.disk_id,
            "chunk_index": self.chunk_index,
            "start": self.start,
            "end": self.end,
            "sha256": self.sha256,
            "vehicles": list(self.vehicles),
            "mutated_offset": self.mutated_offset,
            "original_byte": self.original_byte,
            "corrupted_byte": self.corrupted_byte,
        }


@dataclass(frozen=True)
class FaultPlan:
    scenario: str
    targets: Tuple[FaultTarget, ...] = ()

    def chunks_for_disk(self, disk_id: str) -> List[int]:
        return [t.chunk_index for t in self.targets if t.disk_id == disk_id]

    def affected_vehicles(self) -> Tuple[str, ...]:
        seen = set()
        for target in self.targets:
            # For the same-chunk scenario both disks target one chunk; the
            # union of vehicles is what queries must be flagged for.
            seen.update(target.vehicles)
        return tuple(sorted(seen))

    def to_dict(self) -> dict:
        return {
            "scenario": self.scenario,
            "description": SCENARIO_DESCRIPTIONS.get(self.scenario, ""),
            "targets": [t.to_dict() for t in self.targets],
            "disk_a_chunks": self.chunks_for_disk(DISK_A),
            "disk_b_chunks": self.chunks_for_disk(DISK_B),
            "affected_vehicles": list(self.affected_vehicles()),
        }


SCENARIO_DESCRIPTIONS = {
    "healthy": "两盘副本均完好，所有块都可直接校验通过。",
    "staggered": "原盘与镜像各坏一段且位置错开：任一块至少有一盘完好，全部查询仍应完整准确。",
    "same": "两盘在同一块上同时损坏：该块两盘均不可用，清单中含该块车号的查询标记为不完整并逐笔列出缺失块。",
}


def choose_staggered_chunks(manifest: Manifest) -> Tuple[int, int]:
    n = len(manifest.chunks)
    a = n // 3
    b = (2 * n) // 3
    if b == a:
        b = min(n - 1, a + 1)
    if a == b:
        a = max(0, b - 1)
    return a, b


def choose_same_chunk(manifest: Manifest) -> ChunkInfo:
    """Pick the doubly-damaged chunk.

    Prefer a middle-of-file chunk whose manifest vehicle set is smallest, so
    the sample also leaves other vehicles fully queryable; ties go to the
    lowest index for determinism.
    """
    chunks = manifest.chunks
    n = len(chunks)
    middle = [c for c in chunks if n // 4 <= c.index < (3 * n) // 4] or list(chunks)
    return min(middle, key=lambda c: (len(c.vehicles), c.index))


def normalize_scenario(value: Optional[str]) -> str:
    """Map API/UI spellings (English keys, aliases, Chinese labels) to one of
    the canonical ``SCENARIOS`` values.  Unknown values raise ``ValueError``."""
    if value is None:
        return DEFAULT_SCENARIO
    key = str(value).strip().lower().replace(" ", "").replace("-", "_")
    # Chinese labels are not affected by lower/replace; try the raw trimmed
    # value too so entries with spaces/punctuation still match.
    candidates = [key, str(value).strip()]
    for candidate in candidates:
        if candidate in SCENARIOS:
            return candidate
        mapped = _SCENARIO_ALIASES.get(candidate) or _SCENARIO_ALIASES.get(
            candidate.replace("_", "")
        )
        if mapped:
            return mapped
    raise ValueError(
        f"未知故障样例 {value!r}，可选：{', '.join(SCENARIOS)}"
    )


def plan_scenario(manifest: Manifest, scenario: str) -> FaultPlan:
    scenario = normalize_scenario(scenario)
    if scenario not in SCENARIOS:
        raise ValueError(f"unknown scenario {scenario!r}; choose from {SCENARIOS}")
    if scenario == "healthy":
        return FaultPlan(scenario="healthy")
    if scenario == "staggered":
        a_idx, b_idx = choose_staggered_chunks(manifest)
        targets = (
            _make_target(DISK_A, manifest.chunks[a_idx]),
            _make_target(DISK_B, manifest.chunks[b_idx]),
        )
        return FaultPlan(scenario="staggered", targets=targets)
    chunk = choose_same_chunk(manifest)
    return FaultPlan(
        scenario="same",
        targets=(
            _make_target(DISK_A, chunk),
            _make_target(DISK_B, chunk),
        ),
    )


def _mutation_point(chunk: ChunkInfo) -> int:
    # Mutate a byte a little inside the chunk (not at its very first byte),
    # deterministically, staying within the registered range.
    span = max(1, chunk.length - 1)
    return chunk.start + 8 + (chunk.index * 53) % max(1, span - 8)


def _make_target(disk_id: str, chunk: ChunkInfo) -> FaultTarget:
    offset = _mutation_point(chunk)
    return FaultTarget(
        disk_id=disk_id,
        chunk_index=chunk.index,
        start=chunk.start,
        end=chunk.end,
        sha256=chunk.sha256,
        vehicles=chunk.vehicles,
        mutated_offset=offset,
        original_byte=0,      # filled in while injecting
        corrupted_byte=0,
    )


@dataclass
class RuntimeLayout:
    root: Path
    pristine_path: Path
    paths: Dict[str, Path] = field(default_factory=dict)
    plan: Optional[FaultPlan] = None

    def disk_tuples(self) -> List[Tuple[str, str, str]]:
        return [(disk_id, DISK_LABELS[disk_id], str(self.paths[disk_id]))
                for disk_id in (DISK_A, DISK_B)]


class ScenarioRuntime:
    """Materialises (and re-materialises) the two disk copies in a root dir."""

    def __init__(self, root: str | os.PathLike, pristine_path: str | os.PathLike,
                 manifest: Manifest):
        self.root = Path(root)
        self.pristine_path = Path(pristine_path)
        self.manifest = manifest
        self.root.mkdir(parents=True, exist_ok=True)

    def prepare(self, scenario: str) -> RuntimeLayout:
        plan = plan_scenario(self.manifest, scenario)
        layout = RuntimeLayout(root=self.root, pristine_path=self.pristine_path, plan=plan)
        basename = self.pristine_path.name
        for disk_id in (DISK_A, DISK_B):
            disk_dir = self.root / DISK_DIRNAMES[disk_id]
            if disk_dir.exists():
                shutil.rmtree(disk_dir)
            disk_dir.mkdir(parents=True, exist_ok=True)
            target = disk_dir / basename
            # Buffered copy (1 MiB chunks); the archive is never read whole
            # into memory.  The pristine master is only read here at setup.
            shutil.copyfile(self.pristine_path, target)
            layout.paths[disk_id] = target
            for ftarget in plan.targets:
                if ftarget.disk_id == disk_id:
                    self._inject_corruption(target, ftarget)
        return layout

    @staticmethod
    def _inject_corruption(path: Path, target: FaultTarget) -> None:
        """Flip one byte inside the chunk's registered range in place."""
        with open(path, "r+b", buffering=0) as fh:
            fh.seek(target.mutated_offset)
            raw = fh.read(1)
            if len(raw) != 1:
                raise OSError(f"cannot mutate chunk {target.chunk_index} at {target.mutated_offset}")
            original = raw[0]
            corrupted = original ^ 0xFF
            fh.seek(target.mutated_offset)
            fh.write(bytes([corrupted]))
            fh.flush()
            os.fsync(fh.fileno())
        # Record the actual bytes for the plan/UI.  FaultTarget is frozen with
        # placeholder zeros; return an enriched copy via a fresh plan is overkill,
        # so callers read the mutation details from the deterministic offsets.
        object.__setattr__(target, "original_byte", original)
        object.__setattr__(target, "corrupted_byte", corrupted)
