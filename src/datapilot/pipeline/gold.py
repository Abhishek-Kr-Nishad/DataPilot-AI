"""Gold layer analytical aggregations built from validated Silver data."""

from __future__ import annotations

import datetime as dt
import json
from dataclasses import dataclass
from pathlib import Path

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from datapilot.logging_utils import get_logger
from datapilot.metadata.models import ExecutionMode, LayerMetrics

logger = get_logger(__name__)
_EXCLUDED_REVENUE_STATUSES = ("CANCELLED", "RETURNED")


@dataclass
class GoldResult:
    """Materialized Gold analytical tables and their metrics."""

    tables: dict[str, DataFrame]
    metrics: dict[str, LayerMetrics]


def build_gold_aggregations(
    spark: SparkSession,
    silver_df: DataFrame,
    gold_dir: Path,
    batch_id: str,
    execution_mode: ExecutionMode = "local",
    sidecar_dir: Path | None = None,
) -> GoldResult:
    """Compute currency-separated Gold aggregations excluding CANCELLED/RETURNED revenue."""
    is_recognized = ~F.col("order_status").isin(*_EXCLUDED_REVENUE_STATUSES)
    active_orders = silver_df.filter(is_recognized)
    silver_df.persist(StorageLevel.MEMORY_AND_DISK)

    try:
        daily_revenue_df = (
            silver_df.groupBy("order_date", "currency")
            .agg(
                F.count("order_id").alias("total_orders"),
                F.sum(F.when(is_recognized, 1).otherwise(0)).alias("recognized_orders"),
                F.sum(F.when(F.col("order_status") == "COMPLETED", 1).otherwise(0)).alias(
                    "completed_orders"
                ),
                F.sum(F.when(~is_recognized, 1).otherwise(0)).alias("cancelled_or_returned_orders"),
                F.coalesce(F.sum(F.when(is_recognized, F.col("quantity")).otherwise(0)), F.lit(0)).alias(
                    "total_units"
                ),
                F.round(
                    F.coalesce(
                        F.sum(F.when(is_recognized, F.col("gross_amount")).otherwise(0.0)), F.lit(0.0)
                    ),
                    2,
                ).alias("gross_revenue"),
                F.round(
                    F.coalesce(
                        F.sum(F.when(is_recognized, F.col("discount_amount")).otherwise(0.0)),
                        F.lit(0.0),
                    ),
                    2,
                ).alias("total_discounts"),
                F.round(
                    F.coalesce(
                        F.sum(F.when(is_recognized, F.col("net_amount")).otherwise(0.0)), F.lit(0.0)
                    ),
                    2,
                ).alias("net_revenue"),
                F.round(
                    F.coalesce(
                        F.avg(F.when(is_recognized, F.col("net_amount"))),
                        F.lit(0.0),
                    ),
                    2,
                ).alias("avg_order_value"),
            )
            .orderBy("order_date", "currency")
        )

        category_perf_df = (
            silver_df.groupBy("category", "currency")
            .agg(
                F.count("order_id").alias("total_orders"),
                F.sum(F.when(is_recognized, 1).otherwise(0)).alias("recognized_orders"),
                F.coalesce(F.sum(F.when(is_recognized, F.col("quantity")).otherwise(0)), F.lit(0)).alias(
                    "total_units"
                ),
                F.round(
                    F.coalesce(
                        F.sum(F.when(is_recognized, F.col("gross_amount")).otherwise(0.0)), F.lit(0.0)
                    ),
                    2,
                ).alias("gross_revenue"),
                F.round(
                    F.coalesce(
                        F.sum(F.when(is_recognized, F.col("net_amount")).otherwise(0.0)), F.lit(0.0)
                    ),
                    2,
                ).alias("net_revenue"),
                F.round(
                    F.coalesce(
                        F.avg(F.when(is_recognized, F.col("unit_price"))),
                        F.lit(0.0),
                    ),
                    2,
                ).alias("avg_unit_price"),
                F.sum(F.when(~is_recognized, 1).otherwise(0)).alias("return_or_cancel_count"),
            )
            .orderBy("currency", F.col("net_revenue").desc())
        )

        regional_sales_df = (
            active_orders.groupBy("region", "country", "currency")
            .agg(
                F.count("order_id").alias("total_orders"),
                F.countDistinct("customer_id").alias("unique_customers"),
                F.round(F.sum("net_amount"), 2).alias("net_revenue"),
                F.round(F.avg("net_amount"), 2).alias("avg_order_value"),
            )
            .orderBy("currency", F.col("net_revenue").desc())
        )

        customer_ltv_df = (
            active_orders.groupBy("customer_id", "currency")
            .agg(
                F.count("order_id").alias("order_count"),
                F.sum("quantity").alias("total_units"),
                F.round(F.sum("net_amount"), 2).alias("lifetime_net_spend"),
                F.min("order_timestamp").alias("first_order_at"),
                F.max("order_timestamp").alias("last_order_at"),
            )
            .orderBy("currency", F.col("lifetime_net_spend").desc())
        )

        definitions = {
            "daily_revenue": daily_revenue_df,
            "category_performance": category_perf_df,
            "regional_sales": regional_sales_df,
            "customer_ltv_summary": customer_ltv_df,
        }

        persisted_tables: dict[str, DataFrame] = {}
        metrics_map: dict[str, LayerMetrics] = {}

        if sidecar_dir is not None:
            sidecar_dir.mkdir(parents=True, exist_ok=True)

        for table_name, df in definitions.items():
            # Canonical Gold path: gold/<table_name>/<batch_id>/
            table_path = gold_dir / table_name / batch_id
            table_path.mkdir(parents=True, exist_ok=True)
            df.write.mode("overwrite").parquet(str(table_path))
            persisted = spark.read.parquet(str(table_path))
            row_count = persisted.count()

            # Write summary JSON sidecars outside the Parquet dataset directories so
            # Parquet readers and S3/Athena prefixes stay clean.
            if sidecar_dir is not None:
                preview_rows = []
                for row in persisted.limit(1000).collect():
                    item = {}
                    for k, v in row.asDict().items():
                        if isinstance(v, dt.date | dt.datetime):
                            item[k] = v.isoformat()
                        else:
                            item[k] = v
                    preview_rows.append(item)
                sidecar_path = sidecar_dir / f"{table_name}.json"
                sidecar_path.write_text(json.dumps(preview_rows), encoding="utf-8")

            persisted_tables[table_name] = persisted
            metrics_map[f"gold_{table_name}"] = LayerMetrics(
                layer=f"gold.{table_name}",
                path=str(table_path),
                format="parquet",
                row_count=row_count,
                column_count=len(persisted.columns),
                columns=list(persisted.columns),
                execution_mode=execution_mode,
            )
            logger.info("Gold table materialized: %s rows=%d path=%s", table_name, row_count, table_path)

        return GoldResult(tables=persisted_tables, metrics=metrics_map)
    finally:
        silver_df.unpersist()
