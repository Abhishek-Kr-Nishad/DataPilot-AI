"""Bronze layer ingestion: raw CSV preservation with lineage metadata."""

from __future__ import annotations

import csv
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from datapilot.logging_utils import get_logger
from datapilot.metadata.models import ExecutionMode, LayerMetrics

logger = get_logger(__name__)


@dataclass
class BronzeResult:
    """Outcome of Bronze layer raw ingestion."""

    dataframe: DataFrame
    metrics: LayerMetrics
    raw_columns: list[str]
    row_count: int


def _read_csv_header(raw_csv_path: Path) -> list[str]:
    with raw_csv_path.open("r", encoding="utf-8-sig", newline="") as handle:
        reader = csv.reader(handle)
        return next(reader, [])


def ingest_to_bronze(
    spark: SparkSession,
    raw_csv_path: Path,
    bronze_dir: Path,
    batch_id: str,
    execution_mode: ExecutionMode = "local",
) -> BronzeResult:
    """Ingest a raw CSV file into Bronze Parquet preserving raw strings and corrupt lines.

    Args:
        spark: Active SparkSession.
        raw_csv_path: Path to source CSV file.
        bronze_dir: Base directory for Bronze Parquet output.
        batch_id: Unique batch identifier for lineage tracking.
        execution_mode: Execution environment label ('local' or 'aws').

    Returns:
        BronzeResult containing the Bronze DataFrame and LayerMetrics.
    """
    if not raw_csv_path.exists():
        raise FileNotFoundError(f"Raw input CSV not found: {raw_csv_path}")

    logger.info("Reading raw CSV for Bronze ingestion: %s", raw_csv_path)
    header_cols = [col.strip() for col in _read_csv_header(raw_csv_path) if col is not None]
    reader = (
        spark.read.option("header", "true")
        .option("mode", "PERMISSIVE")
        .option("escape", '"')
        .option("columnNameOfCorruptRecord", "_corrupt_record")
    )
    if header_cols:
        fields = [StructField(col_name, StringType(), True) for col_name in header_cols]
        if "_corrupt_record" not in header_cols:
            fields.append(StructField("_corrupt_record", StringType(), True))
        raw_df = reader.schema(StructType(fields)).csv(str(raw_csv_path))
    else:
        raw_df = reader.option("inferSchema", "false").csv(str(raw_csv_path))

    raw_columns = [c for c in raw_df.columns if c != "_corrupt_record"]
    bronze_df = (
        raw_df.withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_file", F.lit(raw_csv_path.name))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_execution_mode", F.lit(execution_mode))
    )

    output_path = bronze_dir / batch_id
    output_path.mkdir(parents=True, exist_ok=True)
    bronze_df.write.mode("overwrite").parquet(str(output_path))

    persisted_df = spark.read.parquet(str(output_path))
    row_count = persisted_df.count()
    logger.info("Bronze layer materialized: path=%s rows=%d", output_path, row_count)

    metrics = LayerMetrics(
        layer="bronze",
        path=str(output_path),
        format="parquet",
        row_count=row_count,
        column_count=len(persisted_df.columns),
        columns=list(persisted_df.columns),
        execution_mode=execution_mode,
    )
    return BronzeResult(
        dataframe=persisted_df,
        metrics=metrics,
        raw_columns=raw_columns,
        row_count=row_count,
    )
