#!/usr/bin/env python3
"""Pre-generate the chunk manifest for the intact read-only brake CSV.

Example:

    python3 -I tools/build_manifest.py \
        --input app/data/brake_tests.csv \
        --output app/data/brake_tests.manifest.json \
        --chunk-rows 200

The manifest is committed/shipped next to the CSV.  At runtime the dual-disk
reader verifies every whole-row chunk against it before counting any row.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

# Allow running directly from a checkout without installing the package.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.manifest import DEFAULT_CHUNK_ROWS, build_manifest  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    default_input = Path(__file__).resolve().parent.parent / "app" / "data" / "brake_tests.csv"
    default_output = default_input.with_suffix(".manifest.json")
    parser.add_argument("--input", type=Path, default=default_input, help="intact CSV archive")
    parser.add_argument("--output", type=Path, default=default_output, help="manifest JSON path")
    parser.add_argument("--chunk-rows", type=int, default=DEFAULT_CHUNK_ROWS,
                        help="whole data rows per chunk (default %(default)s)")
    args = parser.parse_args()

    manifest = build_manifest(args.input, chunk_rows=args.chunk_rows)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    manifest.write_json(args.output)
    print(
        f"wrote {len(manifest.chunks)} chunks "
        f"({manifest.chunk_rows} rows/chunk, {manifest.size} bytes) "
        f"to {args.output}"
    )
    for chunk in manifest.chunks:
        print(
            f"  #{chunk.index:02d} bytes [{chunk.start},{chunk.end}) "
            f"{chunk.length:6d} B rows={chunk.rows:4d} "
            f"vehicles={len(chunk.vehicles)} sha256={chunk.sha256[:12]}…"
        )


if __name__ == "__main__":
    main()
