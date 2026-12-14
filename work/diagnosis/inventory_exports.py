"""Read-only inventory of a generated export folder.

Usage (inside the spark container):
    python /home/jovyan/work/diagnosis/inventory_exports.py /home/jovyan/data/dev

For each top-level dataset folder it prints the file count, total size, the
folder-name patterns (partition layout) and every distinct Parquet schema with
the number of files using it and the first and last file in name order. It reads
only Parquet footers (pyarrow.parquet.read_schema), never row data, and writes
nothing; redirect stdout to keep the output as evidence.
"""
from __future__ import annotations

import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

import pyarrow.parquet as pq


def folder_pattern(rel_dir: Path) -> str:
    """Replace digits in a relative folder path, so partition folders group together."""
    return re.sub(r"\d", "9", rel_dir.as_posix())


def describe_dataset(dataset: Path) -> None:
    """Print file count, size, folder patterns and distinct schemas for one dataset folder."""
    files = sorted(p for p in dataset.rglob("*") if p.is_file())
    total_bytes = sum(p.stat().st_size for p in files)
    print(f"\n### {dataset.name}/  files={len(files):,}  bytes={total_bytes:,}")

    patterns = Counter(folder_pattern(p.parent.relative_to(dataset)) for p in files)
    for pattern, count in sorted(patterns.items()):
        print(f"  folder pattern {pattern or '.'}: {count:,} files")

    extensions = Counter(p.suffix for p in files)
    print(f"  extensions: {dict(extensions)}")

    schemas: dict[str, list[Path]] = defaultdict(list)
    for path in files:
        if path.suffix == ".parquet":
            schema = pq.read_schema(path)
            # Field names, types and nullability; metadata is left out on purpose.
            key = "; ".join(f"{f.name}:{f.type}{'' if f.nullable else ' NOT NULL'}" for f in schema)
            schemas[key].append(path)
    for number, (key, paths) in enumerate(sorted(schemas.items(), key=lambda kv: kv[1][0]), 1):
        print(f"  schema {number}: {len(paths):,} files, "
              f"first {paths[0].relative_to(dataset)}, last {paths[-1].relative_to(dataset)}")
        for field in key.split("; "):
            print(f"      {field}")

    for path in files:
        if path.suffix != ".parquet":
            with path.open(encoding="utf-8") as handle:
                header = handle.readline().rstrip("\n")
                rows = sum(1 for _ in handle)
            print(f"  {path.relative_to(dataset)}: header [{header}], {rows:,} data lines")


def main() -> int:
    if len(sys.argv) != 2:
        print(__doc__, file=sys.stderr)
        return 2
    root = Path(sys.argv[1])
    if not root.is_dir():
        print(f"not a folder: {root}", file=sys.stderr)
        return 1
    print(f"# Inventory of {root}")
    for dataset in sorted(p for p in root.iterdir() if p.is_dir()):
        describe_dataset(dataset)
    return 0


if __name__ == "__main__":
    sys.exit(main())
