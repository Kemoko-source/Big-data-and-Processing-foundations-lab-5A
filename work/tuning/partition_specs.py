"""Print a table's partition specs and default spec from its current metadata file
(hadoop catalog: <table>/metadata/version-hint.text names it), and its files per spec."""
import json, sys
from pathlib import Path
from kloudkart.session import build_spark

table = sys.argv[1]
spark = build_spark("partition-specs")
if len(sys.argv) > 2:
    spark.sql(sys.argv[2])
    print(f"# ran: {sys.argv[2]}")
folder = Path("/home/jovyan/lake/warehouse") / Path(*table.split(".")[1:]) / "metadata"
version = (folder / "version-hint.text").read_text().strip()
meta = json.loads((folder / f"v{version}.metadata.json").read_text())
for s in meta["partition-specs"]:
    print(f"# spec {s['spec-id']}: {[(f['name'], f['transform'], f['field-id']) for f in s['fields']]}")
print(f"# default-spec-id {meta['default-spec-id']}")
for r in spark.sql(f"SELECT spec_id, count(*) n FROM {table}.files GROUP BY 1 ORDER BY 1").collect():
    print(f"# files in spec {r.spec_id}: {r.n}")
spark.stop()
