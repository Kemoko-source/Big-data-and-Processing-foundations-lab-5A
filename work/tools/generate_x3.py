"""generate_x3.py <out>: the history at 3x volume, for the 3x timing run (runtime_report.md).

The shipped generator refuses --scale above 2.0. This imports it unchanged (no edited copy)
and runs the same steps as its main() at scale 3.0. Scale multiplies the daily order volume,
and every event comes from those orders, so events and order lines both triple; the
customers (300,000), products, promotions and the planted problems' rules stay the same.
IDs are sequential numbers with no fixed width, so 3x cannot make them collide.

The cohort comes from the COHORT environment variable, as for the shipped generator.
The output folder is ours (data/history_x3), never the generator's history folder.
"""
from __future__ import annotations

import os
import sys
import time
from pathlib import Path

sys.path.insert(0, "/home/jovyan/tools")
import generate_history as gh  # noqa: E402  (the shipped file, unmodified)

SCALE = 3.0


def main() -> int:
    out = Path(sys.argv[1])
    if out.exists() and any(out.iterdir()):
        sys.exit(f"{out} is not empty; choose a new folder")
    out.mkdir(parents=True, exist_ok=True)
    cohort = os.environ["COHORT"]
    print(f"Kloud Kart history export v{gh.VERSION}  scale={SCALE} (generate_x3.py)",
          file=sys.stderr)
    t0 = time.time()
    world = gh.World(cohort, SCALE)
    gen = gh.Generator(world, out)
    gen.write_reference()
    gen.run()
    gen.write_corrections()
    total = sum(p.stat().st_size for p in out.rglob("*") if p.is_file())
    files = sum(1 for p in out.rglob("*.parquet"))
    print(f"done in {time.time() - t0:,.0f}s: {files:,} Parquet files, "
          f"{total / 1e9:.2f} GB under {out}", file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
