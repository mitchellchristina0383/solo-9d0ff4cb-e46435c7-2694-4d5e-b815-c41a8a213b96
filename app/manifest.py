"""Pre-generated chunk manifest for a read-only brake archive CSV.

The manifest is built *from the intact archive* (see
``tools/build_manifest.py``) and ships next to the CSV.  The archive is split
into chunks that each contain a fixed number of **whole rows**; for every
chunk the manifest records:

* the exact absolute byte range ``[start, end)`` inside the CSV,
* the SHA-256 of those exact bytes,
* the number of rows and the sorted set of vehicle ids occurring in it.

A chunk is only counted into a query result after its bytes have been read
from a disk and their SHA-256 has been verified against this manifest.

The builder streams the file one line at a time and never holds more than one
chunk in memory.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
from dataclasses import dataclass
from typing import List, Optional, Sequence, Tuple

MANIFEST_FORMAT = "brake-archive-chunk-manifest/1"
DEFAULT_CHUNK_ROWS = 200


@dataclass(frozen=True)
class ChunkInfo:
    """One whole-row chunk and its verification metadata."""

    index: int
    start: int          # absolute offset of the chunk's first byte
    end: int            # absolute offset one past the chunk's last byte
    sha256: str         # hex SHA-256 of the raw bytes [start, end)
    rows: int           # number of CSV data rows in the chunk
    vehicles: Tuple[str, ...]  # sorted, unique vehicle ids in the chunk

    @property
    def length(self) -> int:
        return self.end - self.start

    def to_dict(self) -> dict:
        return {
            "index": self.index,
            "start": self.start,
            "end": self.end,
            "length": self.length,
            "sha256": self.sha256,
            "rows": self.rows,
            "vehicles": list(self.vehicles),
        }

    @classmethod
    def from_dict(cls, data: dict) -> "ChunkInfo":
        return cls(
            index=int(data["index"]),
            start=int(data["start"]),
            end=int(data["end"]),
            sha256=str(data["sha256"]),
            rows=int(data.get("rows", 0)),
            vehicles=tuple(data.get("vehicles", [])),
        )


@dataclass(frozen=True)
class Manifest:
    """The complete chunk manifest for one intact CSV."""

    source: str                       # basename of the intact archive
    size: int                         # total CSV size in bytes
    data_start: int                   # offset of the first data row
    chunk_rows: int                   # target rows per chunk
    source_sha256: str                # SHA-256 of the whole intact CSV
    chunks: Tuple[ChunkInfo, ...]
    format: str = MANIFEST_FORMAT

    # -- serialization ----------------------------------------------------
    def to_dict(self) -> dict:
        return {
            "format": self.format,
            "source": self.source,
            "size": self.size,
            "data_start": self.data_start,
            "chunk_rows": self.chunk_rows,
            "source_sha256": self.source_sha256,
            "chunk_count": len(self.chunks),
            "chunks": [c.to_dict() for c in self.chunks],
        }

    def to_json(self, indent: int = 2) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False, indent=indent) + "\n"

    def write_json(self, path: str | os.PathLike) -> None:
        with open(path, "w", encoding="utf-8", newline="\n") as fh:
            fh.write(self.to_json())

    @classmethod
    def from_dict(cls, data: dict) -> "Manifest":
        chunks = tuple(ChunkInfo.from_dict(c) for c in data.get("chunks", []))
        return cls(
            format=str(data.get("format", MANIFEST_FORMAT)),
            source=str(data["source"]),
            size=int(data["size"]),
            data_start=int(data.get("data_start", 0)),
            chunk_rows=int(data.get("chunk_rows", DEFAULT_CHUNK_ROWS)),
            source_sha256=str(data.get("source_sha256", "")),
            chunks=chunks,
        )

    @classmethod
    def load_json(cls, path: str | os.PathLike) -> "Manifest":
        with open(path, "r", encoding="utf-8") as fh:
            return cls.from_dict(json.load(fh))

    # -- lookups ---------------------------------------------------------
    def chunk_for_offset(self, offset: int) -> Optional[ChunkInfo]:
        """Return the chunk containing ``offset`` (or the next one at a
        chunk boundary).  Returns ``None`` past the last chunk."""
        for chunk in self.chunks:
            if chunk.start <= offset < chunk.end:
                return chunk
        # At an exact boundary return the chunk starting there.
        for chunk in self.chunks:
            if offset == chunk.start:
                return chunk
        return None

    def chunks_for_vehicle(self, vehicle: str) -> List[ChunkInfo]:
        return [c for c in self.chunks if vehicle in c.vehicles]

    def all_vehicles(self) -> Tuple[str, ...]:
        seen = set()
        for chunk in self.chunks:
            seen.update(chunk.vehicles)
        return tuple(sorted(seen))

    def validate_ranges(self) -> List[str]:
        """Structural sanity checks; returns a list of problems (empty = OK)."""
        problems: List[str] = []
        if not self.chunks:
            problems.append("manifest has no chunks")
            return problems
        if self.chunks[0].start != self.data_start:
            problems.append(
                f"first chunk start {self.chunks[0].start} != data_start {self.data_start}"
            )
        for prev, cur in zip(self.chunks, self.chunks[1:]):
            if prev.end != cur.start:
                problems.append(
                    f"chunks {prev.index}/{cur.index} are not contiguous: "
                    f"{prev.end} != {cur.start}"
                )
        last = self.chunks[-1]
        if last.end != self.size:
            problems.append(f"last chunk end {last.end} != file size {self.size}")
        for chunk in self.chunks:
            if len(chunk.sha256) != 64:
                problems.append(f"chunk {chunk.index} has bad sha256")
        return problems


def vehicle_from_row_bytes(line: bytes) -> Optional[str]:
    """Extract the vehicle field (column 2) from one raw CSV row line."""
    text = line.decode("utf-8", errors="replace").rstrip("\r\n")
    try:
        row = next(csv.reader(io.StringIO(text)))
    except (csv.Error, StopIteration):
        return None
    if len(row) < 2 or not row[1]:
        return None
    return row[1]


def build_manifest(
    csv_path: str | os.PathLike,
    chunk_rows: int = DEFAULT_CHUNK_ROWS,
    source_name: Optional[str] = None,
) -> Manifest:
    """Build a manifest by streaming the intact CSV one row at a time.

    Only one chunk's bytes are buffered at a time (a few dozen KB at the
    default chunk size); the whole archive is never read into memory.
    """
    if chunk_rows < 1:
        raise ValueError("chunk_rows must be >= 1")
    path = os.path.abspath(os.fspath(csv_path))
    file_size = os.path.getsize(path)
    whole_hash = hashlib.sha256()

    chunks: List[ChunkInfo] = []
    index = 0
    with open(path, "rb", buffering=0) as fh:
        header = fh.readline()
        if not header:
            raise ValueError(f"archive is empty: {path}")
        whole_hash.update(header)
        data_start = len(header) if header.startswith(b"timestamp,") else 0
        if data_start == 0:
            # No recognised header: the first line is already data.  Rewind
            # so chunking starts at byte 0.
            fh.seek(0)

        while True:
            chunk_start = fh.tell()
            buf = bytearray()
            vehicles = set()
            rows_in_chunk = 0
            while rows_in_chunk < chunk_rows:
                line = fh.readline()
                if not line:
                    break
                whole_hash.update(line)
                buf.extend(line)
                vehicle = vehicle_from_row_bytes(line)
                if vehicle is not None:
                    vehicles.add(vehicle)
                rows_in_chunk += 1
            if rows_in_chunk == 0:
                break
            chunk_end = fh.tell()
            digest = hashlib.sha256(bytes(buf)).hexdigest()
            chunks.append(
                ChunkInfo(
                    index=index,
                    start=chunk_start,
                    end=chunk_end,
                    sha256=digest,
                    rows=rows_in_chunk,
                    vehicles=tuple(sorted(vehicles)),
                )
            )
            index += 1

    manifest = Manifest(
        source=source_name or os.path.basename(path),
        size=file_size,
        data_start=data_start,
        chunk_rows=chunk_rows,
        source_sha256=whole_hash.hexdigest(),
        chunks=tuple(chunks),
    )
    problems = manifest.validate_ranges()
    if problems:
        raise ValueError("manifest range validation failed: " + "; ".join(problems))
    return manifest
