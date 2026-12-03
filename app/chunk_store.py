"""Verified chunk reads across the original disk and the mirror.

The archive has two physical copies ("原盘" / disk A and "镜像" / disk B)
that may each contain a damaged segment.  Every chunk is read as an exact
byte range and verified against the pre-generated :class:`~app.manifest.Manifest`
before its rows are allowed into any result.

Acquisition order is always **original first, mirror as fallback**:

1. Read the chunk's exact ``[start, end)`` range from disk A.
2. If the read fails (OSError / short read) or the SHA-256 does not match,
   record the failure and try the same chunk on disk B.
3. If disk B verifies, the chunk is recovered from the mirror.
4. If both copies fail, the chunk is unavailable on both disks and is
   reported as missing; the scan continues with the next chunk.

Every byte actually returned by a disk read is counted per disk (including
bytes from a chunk that later fails checksum), so the web page can show the
real bytes read from each disk.  The archive is never read whole: one chunk
(a bounded number of whole rows) is the largest unit buffered.
"""

from __future__ import annotations

import hashlib
import os
import threading
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

from .manifest import ChunkInfo, Manifest

@dataclass
class DiskStats:
    """Cumulative read accounting for one physical copy."""

    disk_id: str
    label: str
    path: str
    bytes_read: int = 0          # bytes returned by read calls (incl. bad chunks)
    read_calls: int = 0          # number of range-read attempts
    chunks_verified: int = 0     # chunks whose verified bytes came from this disk
    checksum_failures: int = 0   # attempts where SHA-256 mismatched
    read_errors: int = 0         # attempts that raised / short-read

    def to_dict(self) -> dict:
        return {
            "id": self.disk_id,
            "label": self.label,
            "path": self.path,
            "bytes_read": self.bytes_read,
            "read_calls": self.read_calls,
            "chunks_verified": self.chunks_verified,
            "checksum_failures": self.checksum_failures,
            "read_errors": self.read_errors,
        }


@dataclass
class Attempt:
    """One read+verify attempt against a single disk."""

    disk_id: str
    ok: bool
    bytes_read: int
    sha256: Optional[str] = None
    expected_sha256: Optional[str] = None
    error: Optional[str] = None

    def to_dict(self) -> dict:
        return {
            "disk": self.disk_id,
            "ok": self.ok,
            "bytes_read": self.bytes_read,
            "sha256": self.sha256,
            "expected_sha256": self.expected_sha256,
            "error": self.error,
        }


@dataclass
class Acquisition:
    """A successfully verified chunk payload."""

    chunk: ChunkInfo
    data: bytes
    source_disk: str
    attempts: List[Attempt] = field(default_factory=list)

    @property
    def recovered(self) -> bool:
        """True when the first-choice disk failed and the mirror supplied it."""
        return self.source_disk != self.attempts[0].disk_id if self.attempts else False


class ChunkStore:
    """Reads verified chunks from an ordered list of disk copies."""

    def __init__(
        self,
        manifest: Manifest,
        disks: List[Tuple[str, str, str]],
    ):
        """``disks`` is an ordered list of ``(disk_id, label, path)``;
        the first entry is the original disk and the second the mirror.

        A disk whose file cannot be opened is still registered (with an
        open error); every chunk attempt against it fails and acquisition
        falls through to the next disk.
        """
        self.manifest = manifest
        self._lock = threading.RLock()
        self.disk_ids: List[str] = []
        self.stats: Dict[str, DiskStats] = {}
        self._fds: Dict[str, Optional[int]] = {}
        self._open_errors: Dict[str, str] = {}
        for disk_id, label, path in disks:
            abs_path = os.path.abspath(path)
            self.disk_ids.append(disk_id)
            self.stats[disk_id] = DiskStats(disk_id, label, abs_path)
            try:
                # O_RDONLY; os.pread uses explicit offsets so one fd per disk
                # is safe to share across the reader and catch-up replay threads.
                self._fds[disk_id] = os.open(abs_path, os.O_RDONLY)
            except OSError as exc:
                self._fds[disk_id] = None
                self._open_errors[disk_id] = f"{type(exc).__name__}: {exc}"

    # -- lifecycle -------------------------------------------------------
    def close(self) -> None:
        with self._lock:
            for fd in list(self._fds.values()):
                if fd is not None:
                    try:
                        os.close(fd)
                    except OSError:
                        pass
            self._fds.clear()

    def disk_stats_list(self) -> List[dict]:
        with self._lock:
            return [self.stats[did].to_dict() for did in self.disk_ids]

    def _ordered_stats(self) -> List[DiskStats]:
        return [self.stats[did] for did in self.disk_ids if did in self.stats]

    def totals(self) -> dict:
        with self._lock:
            disks = self._ordered_stats()
            return {
                "bytes_read": sum(d.bytes_read for d in disks),
                "read_calls": sum(d.read_calls for d in disks),
                "checksum_failures": sum(d.checksum_failures for d in disks),
                "read_errors": sum(d.read_errors for d in disks),
                "chunks_verified": sum(d.chunks_verified for d in disks),
            }

    # -- reading ----------------------------------------------------------
    def _read_range(self, disk_id: str, start: int, length: int) -> Tuple[bytes, Optional[str]]:
        """Read up to ``length`` bytes at ``start`` via pread.

        Returns ``(data, error)``; ``error`` is ``None`` only when the full
        range was returned.  Every call is one disk read attempt and the bytes
        actually returned are added to the disk's ``bytes_read`` counter,
        including bytes from a range that later fails verification.
        """
        fd = self._fds.get(disk_id)
        if fd is None:
            error = self._open_errors.get(disk_id, "disk is not open")
            with self._lock:
                st = self.stats[disk_id]
                st.read_calls += 1
                st.read_errors += 1
            return b"", f"disk unreadable: {error}"
        parts: List[bytes] = []
        remaining = length
        offset = start
        io_error: Optional[str] = None
        while remaining > 0:
            try:
                chunk = os.pread(fd, remaining, offset)
            except OSError as exc:
                io_error = f"{type(exc).__name__}: {exc}"
                break
            if not chunk:
                break
            parts.append(chunk)
            got = len(chunk)
            remaining -= got
            offset += got
        data = b"".join(parts)
        with self._lock:
            st = self.stats[disk_id]
            st.read_calls += 1
            st.bytes_read += len(data)
            if io_error is not None or len(data) != length:
                st.read_errors += 1
        if io_error is not None:
            return data, io_error
        if len(data) != length:
            return data, f"short read: wanted {length} bytes, got {len(data)}"
        return data, None

    def acquire(self, chunk_index: int) -> Optional[Acquisition]:
        """Acquire and verify one chunk; ``None`` if every disk fails."""
        acquisition, _attempts = self.acquire_with_attempts(chunk_index)
        return acquisition

    def acquire_with_attempts(
        self, chunk_index: int
    ) -> Tuple[Optional[Acquisition], List[Attempt]]:
        """Like :meth:`acquire` but also returns every disk attempt made.

        When both disks fail the acquisition is ``None`` and the returned
        attempt list explains each failure (read error or checksum mismatch).
        """
        chunk = self.manifest.chunks[chunk_index]
        attempts: List[Attempt] = []
        for disk_id in self.disk_ids:  # priority order (original first)
            data, error = self._read_range(disk_id, chunk.start, chunk.length)
            digest = hashlib.sha256(data).hexdigest() if data else None
            if error is not None:
                attempts.append(
                    Attempt(
                        disk_id=disk_id,
                        ok=False,
                        bytes_read=len(data),
                        sha256=digest,
                        expected_sha256=chunk.sha256,
                        error=error,
                    )
                )
                continue
            assert digest is not None
            if digest != chunk.sha256:
                with self._lock:
                    self.stats[disk_id].checksum_failures += 1
                attempts.append(
                    Attempt(
                        disk_id=disk_id,
                        ok=False,
                        bytes_read=len(data),
                        sha256=digest,
                        expected_sha256=chunk.sha256,
                        error="SHA-256 mismatch (chunk corrupted)",
                    )
                )
                continue
            with self._lock:
                self.stats[disk_id].chunks_verified += 1
            attempts.append(
                Attempt(
                    disk_id=disk_id,
                    ok=True,
                    bytes_read=len(data),
                    sha256=digest,
                    expected_sha256=chunk.sha256,
                )
            )
            return (
                Acquisition(chunk=chunk, data=data, source_disk=disk_id, attempts=attempts),
                attempts,
            )
        return None, attempts

    def verify_disk_file(self, disk_id: str) -> List[dict]:
        """Optional full-chunk verification of one disk (used by diagnostics).

        Streams chunk by chunk; never buffers the whole file.
        """
        results = []
        for chunk in self.manifest.chunks:
            data, error = self._read_range(disk_id, chunk.start, chunk.length)
            if data is None:
                results.append({"index": chunk.index, "ok": False, "error": error})
                continue
            digest = hashlib.sha256(data).hexdigest()
            ok = error is None and digest == chunk.sha256
            results.append(
                {
                    "index": chunk.index,
                    "ok": ok,
                    "error": error or (None if ok else "SHA-256 mismatch"),
                    "sha256": digest,
                }
            )
        return results
