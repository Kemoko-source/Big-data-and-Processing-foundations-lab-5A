"""make_subsets.py <history folder> <output folder> <size> [<size> ...]

<size> is a number of months (3 -> months_03) or, below one month, a number of days
prefixed with d (d7 -> days_07).

Builds "the first N months of the history" folders for finding the largest scale the
analyst's Pandas script survives under 2 GB. Each subset has the same layout as the
history folder and holds symbolic links to the raw files, so nothing is copied, moved or
changed in the generator's output.

A file belongs to the first N months (N counted from 1 Oct 2024) when:
  clickstream, old platform   folder year=YYYY/month=MM is before the cut-off month
  clickstream, new platform   folder ingest_date=YYYY-MM-DD is before the cut-off date
  orders                      export_date=YYYY-MM-DD is before the cut-off date + 7 days,
                              so the export holding the last month is included
  reference                   always (the analyst's script needs both files)

A day subset (first N days of Oct 2024) cannot be made of whole files: one October file
holds 1.5 M rows. Its clickstream and order files are new Parquet files, written with the
same schema and folder layout, holding only rows whose event_ts / order_ts is before the
cut-off. The raw files are only read.

Prints files, bytes and rows (from Parquet footers) per subset. Run in the spark container:
  ./scripts/dc.sh exec -T spark python /home/jovyan/work/baseline/make_subsets.py \
      /home/jovyan/data/history /home/jovyan/lake/scratch/baseline 1 2 3
"""
import datetime as dt
import os
import re
import shutil
import sys
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

HISTORY_START = dt.date(2024, 10, 1)


def cutoff(months: int) -> dt.date:
    """First day after the first <months> months of the history."""
    month_index = HISTORY_START.month - 1 + months
    return dt.date(HISTORY_START.year + month_index // 12, month_index % 12 + 1, 1)


def wanted(relative: str, end: dt.date) -> bool:
    """Whether a raw file belongs to the subset ending (exclusively) at <end>."""
    if relative.startswith("reference/"):
        return True
    if relative.startswith("clickstream/"):
        old = re.search(r"year=(\d{4})/month=(\d{2})/", relative)
        if old:
            return dt.date(int(old[1]), int(old[2]), 1) < end
        new = re.search(r"ingest_date=(\d{4}-\d{2}-\d{2})/", relative)
        if new:
            return dt.date.fromisoformat(new[1]) < end
    if relative.startswith("orders/"):
        export = re.search(r"export_date=(\d{4}-\d{2}-\d{2})", relative)
        if export:
            return dt.date.fromisoformat(export[1]) < end + dt.timedelta(days=7)
    raise ValueError(f"no subset rule for {relative}")


def main() -> int:
    history, target_root = Path(sys.argv[1]), Path(sys.argv[2])
    sizes = sys.argv[3:]
    files = sorted(str(p.relative_to(history)) for p in history.rglob("*")
                   if p.is_file() and not str(p.relative_to(history)).startswith("corrections/"))
    rows = {f: pq.ParquetFile(history / f).metadata.num_rows for f in files if f.endswith(".parquet")}

    for size in sizes:
        if size.startswith("d"):
            build_days(history, target_root, files, int(size[1:]))
            continue
        months = int(size)
        end = cutoff(months)
        target = target_root / f"months_{months:02d}"
        if target.exists():
            shutil.rmtree(target)              # our own scratch folder, links only
        chosen = [f for f in files if wanted(f, end)]
        for f in chosen:
            link = target / f
            link.parent.mkdir(parents=True, exist_ok=True)
            os.symlink(history / f, link)
        events = sum(rows[f] for f in chosen if f.startswith("clickstream/"))
        lines = sum(rows[f] for f in chosen if f.startswith("orders/"))
        size_bytes = sum((history / f).stat().st_size for f in chosen)
        print(f"months_{months:02d}: files up to {end - dt.timedelta(days=1)}, {len(chosen):,} files, "
              f"{size_bytes / 2**20:,.0f} MiB, {events:,} event rows, {lines:,} order-line rows")
    return 0


def build_days(history: Path, target_root: Path, files: list[str], days: int) -> None:
    """First <days> days of Oct 2024: filtered copies of the first month's data files."""
    assert 1 <= days <= 31, days
    end = dt.datetime.combine(HISTORY_START, dt.time()) + dt.timedelta(days=days)
    target = target_root / f"days_{days:02d}"
    if target.exists():
        shutil.rmtree(target)                  # our own scratch folder
    events = lines = size_bytes = 0
    for f in (f for f in files if wanted(f, cutoff(1))):
        out = target / f
        out.parent.mkdir(parents=True, exist_ok=True)
        if f.startswith("reference/"):
            os.symlink(history / f, out)
            continue
        table = pq.read_table(history / f)
        column = "event_ts" if f.startswith("clickstream/") else "order_ts"
        kept = table.filter(pc.less(table[column], pa.scalar(end, type=table.schema.field(column).type)))
        pq.write_table(kept, out)
        size_bytes += out.stat().st_size
        if f.startswith("clickstream/"):
            events += kept.num_rows
        else:
            lines += kept.num_rows
    print(f"days_{days:02d}: rows before {end:%Y-%m-%d}, {events:,} event rows, "
          f"{lines:,} order-line rows, {size_bytes / 2**20:,.0f} MiB written")


if __name__ == "__main__":
    sys.exit(main())
