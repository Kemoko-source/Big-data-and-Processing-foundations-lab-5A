"""The promotion question's heavy step on the Pandas laptop (2 CPU, 2 GiB), written to fit.

    python single_machine_windows.py --data /home/jovyan/data/history \
        --spark-windows /home/jovyan/work/evidence/baseline/spark_windows.csv [--copies 3]

What it computes: views, cart adds and purchases in every promotion window and comparison
window (the event measures of lake.curated.promotion_windows), from the raw exports, with
the pipeline's rules: both platforms' event type names (tables.EVENT_TYPE_MAP_ROWS), a
repeated event id counted once (first copy by arrival date, then file), the same window
rules as jobs/kloudkart/promotions.py (_windows). Order lines (5 % of the rows, with the
clock fix, superseded exports and corrections) are not re-implemented here.

Why it fits where the analyst's script dies: the question needs only the events inside
the windows (about 4 % of the rows). Each row group's footer statistics (min/max event
time) decide whether it is read at all; only 4 columns are read; rows outside every
window are dropped while reading; ids are kept as 64-bit hashes, not strings.

--copies N reads every file N times with distinct ids per copy: N times the volume, every
event N times (counts multiply by N; checked against Spark x N).
Only pandas, numpy and pyarrow (what the laptop image has). Reads the exports, writes nothing
there.
"""
from __future__ import annotations

import argparse
import datetime as dt
import glob
import os
import resource
import sys
import time

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

UTC = dt.timezone.utc
# Copied from jobs/kloudkart (events.py, promotions.py), not imported: the laptop image has no
# pyspark and every kloudkart module imports it. A drift shows up in the check against Spark.
HISTORY_START = dt.datetime(2024, 10, 1, tzinfo=UTC)
COMPARISON_WEEKS = 4
DATA_GAPS = [dt.date(2025, 7, 12), dt.date(2025, 7, 13)]   # = lake.config.data_gaps
# Position in each list = curated type: 0 view, 1 add_to_cart, 2 purchase (others not needed).
TYPE_NAMES = {"v1": ["page_view", "cart_add", "purchase"], "v2": ["view", "add_to_cart", "purchase"]}
BATCH_ROWS = 250_000
COLUMNS = ["event_id", "event_type", "event_ts", "product_id"]


def us(t: dt.datetime) -> int:
    return int(t.timestamp() * 1_000_000)


def windows(promos: pd.DataFrame) -> list[dict]:
    """Same rules as promotions._windows (copied, see the constants): own window + 4 weeks
    back, with drop reasons."""
    spans = [(r.start, r.end) for r in promos.itertuples()]
    out = []
    for p in promos.itertuples():
        cat = None if p.category == "ALL" else p.category
        out.append(dict(promo_code=p.promo_code, window_kind="promotion", weeks_before=0,
                        start=p.start, end=p.end, category=cat, dropped=None))
        for k in range(1, COMPARISON_WEEKS + 1):
            s, e = p.start - dt.timedelta(weeks=k), p.end - dt.timedelta(weeks=k)
            if s < HISTORY_START:
                reason = "before_history"
            elif any(s < qe and e > qs for qs, qe in spans):
                reason = "overlaps_promotion"
            elif any(s < dt.datetime.combine(g + dt.timedelta(days=1), dt.time(), UTC)
                     and e > dt.datetime.combine(g, dt.time(), UTC) for g in DATA_GAPS):
                reason = "data_gap"
            else:
                reason = None
            out.append(dict(promo_code=p.promo_code, window_kind="comparison", weeks_before=k,
                            start=s, end=e, category=cat, dropped=reason))
    return out


def merged(intervals: list[tuple[int, int]]) -> tuple[np.ndarray, np.ndarray]:
    starts, ends = [], []
    for s, e in sorted(intervals):
        if starts and s <= ends[-1]:
            ends[-1] = max(ends[-1], e)
        else:
            starts.append(s)
            ends.append(e)
    return np.array(starts, dtype=np.int64), np.array(ends, dtype=np.int64)


def inside(ts: np.ndarray, starts: np.ndarray, ends: np.ndarray) -> np.ndarray:
    i = np.searchsorted(starts, ts, side="right") - 1
    return (i >= 0) & (ts < ends[np.clip(i, 0, None)])


def stat_us(v) -> int:
    if v.tzinfo is None:            # v1 event_ts is naive local time; Ghana is UTC+0
        v = v.replace(tzinfo=UTC)
    return us(v)


def rss_gib() -> float:
    """Current resident memory (VmRSS), for the progress lines."""
    with open("/proc/self/status") as f:
        kb = next(int(l.split()[1]) for l in f if l.startswith("VmRSS"))
    return kb / 2**20


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", required=True)
    ap.add_argument("--spark-windows", required=True)
    ap.add_argument("--copies", type=int, default=1)
    args = ap.parse_args()
    t0 = time.monotonic()

    promos = pd.read_csv(os.path.join(args.data, "reference", "promotions.csv"))
    promos["start"] = pd.to_datetime(promos["starts_at_local"]).dt.tz_localize("UTC").map(lambda t: t.to_pydatetime())
    promos["end"] = pd.to_datetime(promos["ends_at_local"]).dt.tz_localize("UTC").map(lambda t: t.to_pydatetime())
    wins = windows(promos)
    used = [w for w in wins if w["dropped"] is None]
    starts, ends = merged([(us(w["start"]), us(w["end"])) for w in used])

    # Category code per product; an event counts only in windows for its category or ALL,
    # so it is filtered by its own category's intervals while reading.
    products = pd.read_parquet(os.path.join(args.data, "reference", "products.parquet"),
                               columns=["product_id", "category"])
    names = sorted(products["category"].dropna().unique())
    code = {n: i for i, n in enumerate(names)}
    cat_of = np.full(int(products["product_id"].max()) + 2, -1, dtype=np.int16)
    cat_of[products["product_id"].to_numpy()] = products["category"].map(code).fillna(-1).to_numpy(np.int16)
    by_cat = {c: merged([(us(w["start"]), us(w["end"])) for w in used
                         if w["category"] is None or code.get(w["category"]) == c])
              for c in range(-1, len(names))}

    files = sorted(glob.glob(os.path.join(args.data, "clickstream", "**", "*.parquet"), recursive=True))
    cols = {k: [] for k in ("platform", "id", "kind", "ts", "cat", "order")}
    kept_n, groups_total, groups_read, rows_read = 0, 0, 0, 0
    for file_no, path in enumerate(files):
        rel = os.path.relpath(path, os.path.join(args.data, "clickstream")).replace(os.sep, "/")
        if file_no % 500 == 0 or (rel.startswith("year=") and file_no % 25 == 0):
            print(f"# progress file {file_no:,}/{len(files):,}: {rows_read:,} rows read, "
                  f"{kept_n:,} kept, RSS {rss_gib():.2f} GiB, {time.monotonic() - t0:,.0f} s",
                  flush=True)
        if rel.startswith("year="):
            platform = "v1"
            y, m = int(rel[5:9]), int(rel.split("/")[1][6:8])
            arrival = (dt.date(y, m, 1) - dt.date(1970, 1, 1)).days
        else:
            platform = "v2"
            arrival = (dt.date.fromisoformat(rel[12:22]) - dt.date(1970, 1, 1)).days
        order = np.int64(arrival) << 20 | np.int64(file_no)   # first copy: arrival, then file
        pf = pq.ParquetFile(path)
        ts_col = pf.schema_arrow.get_field_index("event_ts")
        for g in range(pf.metadata.num_row_groups):
            groups_total += 1
            st = pf.metadata.row_group(g).column(ts_col).statistics
            if st is not None and st.has_min_max:
                lo, hi = stat_us(st.min), stat_us(st.max)
                i = np.searchsorted(starts, hi, side="right") - 1   # last window starting <= hi
                if i < 0 or ends[i] <= lo:
                    continue                                        # no window touches [lo, hi]
            groups_read += 1
            # In batches, filtered before anything becomes a Python object: the old platform's
            # files hold a whole month each, so footers cannot skip them
            # (single_machine_x1_r1_oom_trace.txt, single_machine_x1_r2.txt).
            for batch in pf.iter_batches(batch_size=BATCH_ROWS, row_groups=[g], columns=COLUMNS):
                rows_read += batch.num_rows
                ts_all = batch.column(COLUMNS.index("event_ts")).cast(pa.int64()).to_numpy()
                pid = batch.column(COLUMNS.index("product_id")).fill_null(-1).to_numpy()
                cat = np.where((pid >= 0) & (pid < len(cat_of)), cat_of[np.clip(pid, 0, len(cat_of) - 1)], -1)
                keep = np.zeros(len(ts_all), dtype=bool)
                for c in np.unique(cat):
                    sel = cat == c
                    keep[sel] = inside(ts_all[sel], *by_cat[int(c)])
                if not keep.any():
                    continue
                kept = batch.filter(pa.array(keep))
                kind = (pc.index_in(kept.column(COLUMNS.index("event_type")),
                                    value_set=pa.array(TYPE_NAMES[platform]))
                        .fill_null(-1).to_numpy(zero_copy_only=False).astype(np.int8))
                ok = kind >= 0
                kept = kept.filter(pa.array(ok))
                ids = pd.util.hash_array(kept.column(COLUMNS.index("event_id")).to_numpy(zero_copy_only=False))
                n = len(ids)
                for copy in range(args.copies):
                    cols["platform"].append(np.full(n, platform == "v2", dtype=np.int8))
                    cols["id"].append(ids ^ np.uint64((copy * 0x9E3779B97F4A7C15) % 2**64))
                    cols["kind"].append(kind[ok])
                    cols["ts"].append(ts_all[keep][ok])
                    cols["cat"].append(cat[keep][ok].astype(np.int16))
                    cols["order"].append(np.full(n, order, dtype=np.int64))
                    kept_n += n
    t_read = time.monotonic() - t0
    print(f"# read done: {rows_read:,} rows read, {kept_n:,} kept, RSS {rss_gib():.2f} GiB, "
          f"{t_read:,.0f} s", flush=True)
    a = {}
    for k in list(cols):              # join one column at a time and free its chunks
        a[k] = np.concatenate(cols.pop(k))
    # One 64-bit key per (platform, event id); a repeated event counts once: the first copy
    # by arrival, then file (as the pipeline). Done in 8 slices by the key's top bits: every
    # copy of an event has the same key, so it is in the same slice, and each sort holds
    # 1/8 of the rows (the whole-array sort ran out of memory at 3x: single_machine_x3_r1.txt).
    key = a.pop("id") ^ (a.pop("platform").astype(np.uint64) << np.uint64(63))
    kept_before, kept_after = len(key), 0
    counts = np.zeros((len(used), 3), dtype=np.int64)
    starts_us = np.array([us(w["start"]) for w in used])
    ends_us = np.array([us(w["end"]) for w in used])
    cats = np.array([-1 if w["category"] is None else code.get(w["category"], -2) for w in used])
    slice_of = (key >> np.uint64(61)).astype(np.int8)
    for part in range(8):
        sel = np.flatnonzero(slice_of == part)
        k, o = key[sel], a["order"][sel]
        idx = np.lexsort((o, k))
        ks = k[idx]
        first = np.ones(len(idx), dtype=bool)
        first[1:] = ks[1:] != ks[:-1]
        pick = sel[idx[first]]
        kept_after += len(pick)
        ts, kind, cat = a["ts"][pick], a["kind"][pick], a["cat"][pick]
        del k, o, idx, ks, first, pick, sel
        for j in range(len(used)):
            m = (ts >= starts_us[j]) & (ts < ends_us[j])
            if cats[j] != -1:
                m &= cat == cats[j]
            counts[j] += np.bincount(kind[m], minlength=3)
    del a, key, slice_of

    result = [dict(promo_code=w["promo_code"], window_kind=w["window_kind"],
                   weeks_before=w["weeks_before"], views=int(c[0]), cart_adds=int(c[1]),
                   purchases=int(c[2])) for w, c in zip(used, counts)]
    mine = pd.DataFrame(result)
    wall = time.monotonic() - t0
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024

    spark = pd.read_csv(args.spark_windows)
    key = ["promo_code", "window_kind", "weeks_before"]
    both = mine.merge(spark, on=key, how="outer", suffixes=("", "_spark"), indicator=True)
    diff = both[(both["_merge"] != "both")
                | (both["views"] != both["views_spark"] * args.copies)
                | (both["cart_adds"] != both["cart_adds_spark"] * args.copies)
                | (both["purchases"] != both["purchases_spark"] * args.copies)]

    cg = lambda f: open(f"/sys/fs/cgroup/{f}").read().strip() if os.path.exists(f"/sys/fs/cgroup/{f}") else "?"
    print(f"# single-machine windows: copies={args.copies}, python {sys.version.split()[0]}, "
          f"pandas {pd.__version__}; cgroup memory.max={cg('memory.max')} cpu.max={cg('cpu.max')}")
    print(f"# files {len(files):,}; row groups read {groups_read:,} of {groups_total:,} "
          f"(skipped by footer min/max); rows read {rows_read * args.copies:,}; rows inside a window "
          f"{kept_before:,}; after repeated ids removed {kept_after:,}")
    print(f"# windows measured {len(used)}; read {t_read:,.1f} s; total {wall:,.1f} s; "
          f"peak RSS {peak / 2**30:,.2f} GiB")
    print(f"# {'PASS' if diff.empty else 'FAIL'} vs Spark promotion_windows (x{args.copies}): "
          f"{len(diff)} of {len(used)} windows differ")
    if not diff.empty:
        print(diff.head(10).to_string())
    return 0 if diff.empty else 1


if __name__ == "__main__":
    sys.exit(main())
