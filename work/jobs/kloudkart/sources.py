"""Source contracts and readers for the generator's exports.

Every Parquet file's own schema (its footer) must match exactly one known contract
version, or the run stops with a message naming the files and the difference. Each
version is then read by Spark with an explicit StructType built from the same contract,
so the contract is written once. Nothing here infers or merges schemas, and nothing
writes to the export folders.
"""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pyarrow.parquet as pq
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

# Arrow type names as written in the Parquet footers, and the Spark type each is read as.
# A naive timestamp[us] is read as TIMESTAMP_NTZ (no zone attached); a UTC one as TIMESTAMP.
ARROW_TO_SPARK = {
    "string": T.StringType(),
    "int32": T.IntegerType(),
    "int64": T.LongType(),
    "double": T.DoubleType(),
    "date32[day]": T.DateType(),
    "timestamp[us]": T.TimestampNTZType(),
    "timestamp[us, tz=UTC]": T.TimestampType(),
    "decimal128(12, 2)": T.DecimalType(12, 2),
}


@dataclass(frozen=True)
class Contract:
    """One schema version of one export: file columns (from the footer) plus folder partitions."""

    name: str
    columns: tuple[tuple[str, str], ...]          # (column, arrow type) in file order
    partitions: tuple[tuple[str, T.DataType], ...]  # (folder key, Spark type)

    def spark_schema(self) -> T.StructType:
        """The explicit StructType Spark reads this version with."""
        fields = [T.StructField(name, ARROW_TO_SPARK[arrow], True) for name, arrow in self.columns]
        fields += [T.StructField(name, dtype, True) for name, dtype in self.partitions]
        return T.StructType(fields)


_EVENT_COMMON_HEAD = (("event_id", "string"), ("session_id", "string"),
                      ("customer_id", "int64"), ("product_id", "int32"),
                      ("event_type", "string"))
_EVENT_COMMON_TAIL = (("device", "string"), ("city", "string"),
                      ("referrer", "string"), ("order_id", "string"))

CLICKSTREAM_CONTRACTS = (
    Contract(
        name="clickstream_v1_old_platform",
        columns=_EVENT_COMMON_HEAD + (("event_ts", "timestamp[us]"), ("price_ghs", "double"))
        + _EVENT_COMMON_TAIL,
        partitions=(("year", T.IntegerType()), ("month", T.IntegerType())),
    ),
    Contract(
        name="clickstream_v2_new_platform",
        columns=_EVENT_COMMON_HEAD
        + (("event_ts", "timestamp[us, tz=UTC]"), ("price_pesewas", "int64"))
        + _EVENT_COMMON_TAIL + (("app_version", "string"),),
        partitions=(("ingest_date", T.DateType()),),
    ),
)


def _order_columns(customer_id_type: str) -> tuple[tuple[str, str], ...]:
    """Order-line columns; only the customer_id type differs between the two versions."""
    return (("order_id", "string"), ("line_no", "int32"), ("customer_id", customer_id_type),
            ("product_id", "int32"), ("quantity", "int32"),
            ("unit_price_ghs", "decimal128(12, 2)"), ("discount_ghs", "decimal128(12, 2)"),
            ("promo_code", "string"), ("order_ts", "timestamp[us]"), ("channel", "string"),
            ("city", "string"), ("status", "string"), ("exported_at", "timestamp[us]"))


ORDER_CONTRACTS = (
    Contract("orders_v1_numeric_customer", _order_columns("int64"),
             (("export_date", T.DateType()),)),
    Contract("orders_v2_string_customer", _order_columns("string"),
             (("export_date", T.DateType()),)),
)

PRODUCTS_CONTRACT = Contract(
    "products_v1",
    (("product_id", "int32"), ("product_name", "string"), ("category", "string"),
     ("subcategory", "string"), ("brand", "string"), ("list_price_ghs", "decimal128(12, 2)"),
     ("launched_on", "date32[day]")),
    (),
)

# CSV sources: typed, PERMISSIVE, with the raw line kept in _corrupt for quarantine.
PROMOTIONS_SCHEMA = T.StructType([
    T.StructField("promo_code", T.StringType(), True),
    T.StructField("promo_name", T.StringType(), True),
    T.StructField("category", T.StringType(), True),
    T.StructField("hero_product_id", T.IntegerType(), True),
    T.StructField("discount_pct", T.IntegerType(), True),
    T.StructField("starts_at_local", T.TimestampNTZType(), True),
    T.StructField("ends_at_local", T.TimestampNTZType(), True),
    T.StructField("_corrupt", T.StringType(), True),
])

CORRECTIONS_SCHEMA = T.StructType([
    T.StructField("order_id", T.StringType(), True),
    T.StructField("line_no", T.IntegerType(), True),
    T.StructField("correct_discount_ghs", T.DecimalType(12, 2), True),
    T.StructField("reason", T.StringType(), True),
    T.StructField("raised_on", T.DateType(), True),
    T.StructField("_corrupt", T.StringType(), True),
])


class SchemaContractError(RuntimeError):
    """A source file matches no known contract: stop rather than guess."""


def _footer_columns(path: Path) -> tuple[tuple[str, str], ...]:
    """(column, arrow type) pairs from one Parquet file's footer; reads no row data."""
    return tuple((field.name, str(field.type)) for field in pq.read_schema(path))


def classify_files(dataset_dir: Path, contracts: tuple[Contract, ...]) -> dict[Contract, list[str]]:
    """classify_files <dataset_dir> <contracts>: group every Parquet file by the contract it matches.

    Raises SchemaContractError listing every file that matches none, with the column
    differences against each contract, so a changed export stops the run loudly.
    """
    return classify_paths(sorted(dataset_dir.rglob("*.parquet")), contracts, dataset_dir)


def classify_paths(files: list[Path], contracts: tuple[Contract, ...],
                   dataset_dir: Path) -> dict[Contract, list[str]]:
    """classify_paths <files> <contracts> <dataset_dir>: as classify_files, for chosen files only."""
    by_columns = {c.columns: c for c in contracts}
    groups: dict[Contract, list[str]] = {c: [] for c in contracts}
    unknown: dict[tuple[tuple[str, str], ...], list[Path]] = {}
    if not files:
        raise SchemaContractError(f"no Parquet files under {dataset_dir}")
    for path in files:
        columns = _footer_columns(path)
        contract = by_columns.get(columns)
        if contract is None:
            unknown.setdefault(columns, []).append(path)
        else:
            groups[contract].append(str(path))
    if unknown:
        lines = [f"{sum(len(v) for v in unknown.values())} file(s) under {dataset_dir} "
                 "match no known schema contract:"]
        for columns, paths in unknown.items():
            lines.append(f"  {len(paths)} file(s), e.g. {paths[0]}")
            for contract in contracts:
                missing = sorted(set(contract.columns) - set(columns))
                extra = sorted(set(columns) - set(contract.columns))
                lines.append(f"    vs {contract.name}: missing {missing}, unexpected {extra}")
        raise SchemaContractError("\n".join(lines))
    return groups


def collapse_to_folders(paths: list[str]) -> list[str]:
    """collapse_to_folders <paths>: the same files, named by folder where every file Spark
    would read in that folder is in <paths> (and it has no sub-folders), else by file.
    Spark skips names starting with "_" or "."; any other file, Parquet or not, counts.

    Spark lists each path it is given; past 32 paths it runs a listing job with one task
    per path (spark.sql.sources.parallelPartitionDiscovery.threshold, default 32, Spark
    4.1.3 docs /docs/4.1.3/sql-performance-tuning.html). 9,229 file paths cost 95 s in
    the first full rebuild; their 459 folders hold exactly the same files.
    """
    wanted = set(paths)
    by_folder: dict[Path, list[str]] = {}
    for p in paths:
        by_folder.setdefault(Path(p).parent, []).append(p)
    result = []
    for folder, files in sorted(by_folder.items()):
        entries = [f for f in folder.iterdir() if not f.name.startswith(("_", "."))]
        has_subfolders = any(f.is_dir() for f in entries)
        if not has_subfolders and {str(f) for f in entries} <= wanted:
            result.append(str(folder))
        else:
            result.extend(sorted(files))
    return result


def read_contract(spark: SparkSession, dataset_dir: Path, contract: Contract,
                  paths: list[str]) -> DataFrame:
    """Read one contract's files with its explicit schema, plus the source file path."""
    reader = spark.read.schema(contract.spark_schema())
    if contract.partitions:
        reader = reader.option("basePath", str(dataset_dir))
    return reader.parquet(*collapse_to_folders(paths)) \
        .withColumn("source_file", F.col("_metadata.file_path"))


def read_csv_permissive(spark: SparkSession, path: Path, schema: T.StructType) -> DataFrame:
    """Read a CSV with an explicit schema; bad lines are kept whole in _corrupt, never dropped.

    enforceSchema=false makes Spark check the header against the schema's column names.
    The result is cached: Spark refuses queries that reference only the corrupt column
    of an uncached CSV read.
    """
    return (
        spark.read.schema(schema)
        .option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("columnNameOfCorruptRecord", "_corrupt")
        .option("enforceSchema", "false")
        .option("timestampNTZFormat", "yyyy-MM-dd HH:mm")
        .option("dateFormat", "yyyy-MM-dd")
        .csv(str(path))
        .withColumn("source_file", F.col("_metadata.file_path"))
        .cache()
    )
