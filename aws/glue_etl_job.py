"""AWS Glue 5.0 (Apache Spark 3.5) compatible PySpark ETL job for DataPilot AI.

Aligned with local Bronze -> Silver -> Quarantine -> Gold transformation contracts
(strict discount parsing, corrupt CSV record quarantine, 17-column quarantine schema,
recognized-revenue KPI rules excluding CANCELLED/RETURNED, currency-separated Gold
tables, and canonical gold/<table_name>/<batch_id>/ S3 prefixes).

Can execute inside AWS Glue 5.0 (Spark 3.5) via awsglue.context.GlueContext and Job,
or be imported directly in local unit tests using SparkSession. Never claims local
execution is an AWS Glue cloud run.
"""

from __future__ import annotations

import sys
from typing import Any

from pyspark import StorageLevel
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

VALID_ORDER_STATUSES = ("COMPLETED", "SHIPPED", "PROCESSING", "CANCELLED", "RETURNED")
VALID_CURRENCIES = ("USD", "EUR", "GBP", "INR", "CAD", "SGD")
EXCLUDED_REVENUE_STATUSES = ("CANCELLED", "RETURNED")
REQUIRED_RAW_COLUMNS = (
    "order_id",
    "customer_id",
    "order_timestamp",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
    "discount_pct",
    "currency",
    "payment_method",
    "order_status",
    "country",
    "region",
)
QUARANTINE_COLUMNS = (
    "order_id",
    "customer_id",
    "order_timestamp",
    "product_id",
    "product_name",
    "category",
    "quantity",
    "unit_price",
    "discount_pct",
    "currency",
    "order_status",
    "country",
    "region",
    "_batch_id",
    "_source_file",
    "_ingested_at",
    "_quarantine_reason",
)


def _blank_to_null(col_name: str):
    trimmed = F.trim(F.col(col_name))
    return F.when(F.col(col_name).isNull() | (trimmed == ""), F.lit(None)).otherwise(trimmed)


def validate_contract(columns: list[str]) -> list[str]:
    """Return missing required columns from an ingested CSV/Bronze DataFrame."""
    audit_cols = {
        "_batch_id",
        "_source_file",
        "_ingested_at",
        "_execution_mode",
        "_corrupt_record",
    }
    col_set = {c for c in columns if c not in audit_cols}
    return [col_name for col_name in REQUIRED_RAW_COLUMNS if col_name not in col_set]


def _read_raw_csv_with_corrupt_capture(spark: SparkSession, input_uri: str) -> DataFrame:
    """Read CSV preserving strings and routing malformed CSV lines into _corrupt_record."""
    header_probe = (
        spark.read.option("header", "true")
        .option("inferSchema", "false")
        .option("mode", "PERMISSIVE")
        .option("escape", '"')
        .csv(input_uri)
    )
    header_cols = [col.strip() for col in header_probe.columns]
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
        return reader.schema(StructType(fields)).csv(input_uri)
    return header_probe


def run_medallion_etl(
    spark: SparkSession,
    input_uri: str,
    bronze_uri: str,
    silver_uri: str,
    quarantine_uri: str,
    gold_uri: str,
    batch_id: str,
    execution_mode: str = "aws_glue",
) -> dict[str, Any]:
    """Execute Bronze -> Silver -> Gold Medallion ETL using canonical S3/local paths."""
    spark.conf.set("spark.sql.ansi.enabled", "false")

    raw_df = _read_raw_csv_with_corrupt_capture(spark, input_uri)
    missing_cols = validate_contract(list(raw_df.columns))
    if missing_cols:
        raise ValueError(f"Schema drift detected in {input_uri}: missing columns {missing_cols}")

    bronze_df = (
        raw_df.withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_source_file", F.lit(input_uri))
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_execution_mode", F.lit(execution_mode))
    )
    bronze_df.persist(StorageLevel.MEMORY_AND_DISK)
    evaluated: DataFrame | None = None
    silver_df: DataFrame | None = None

    try:
        bronze_df.write.mode("overwrite").parquet(bronze_uri)
        bronze_count = bronze_df.count()

        has_corrupt_col = "_corrupt_record" in bronze_df.columns
        discount_pct_raw = _blank_to_null("discount_pct")

        normalized = (
            bronze_df.withColumn("order_id_clean", _blank_to_null("order_id"))
            .withColumn("customer_id_clean", _blank_to_null("customer_id"))
            .withColumn("product_id_clean", _blank_to_null("product_id"))
            .withColumn("product_name_clean", _blank_to_null("product_name"))
            .withColumn("category_clean", F.initcap(_blank_to_null("category")))
            .withColumn("currency_clean", F.upper(_blank_to_null("currency")))
            .withColumn("payment_method_clean", F.upper(_blank_to_null("payment_method")))
            .withColumn("order_status_clean", F.upper(_blank_to_null("order_status")))
            .withColumn("country_clean", F.upper(_blank_to_null("country")))
            .withColumn("region_clean", _blank_to_null("region"))
            .withColumn(
                "order_ts_parsed",
                F.coalesce(
                    F.expr("try_to_timestamp(trim(order_timestamp), 'yyyy-MM-dd HH:mm:ss')"),
                    F.expr("try_to_timestamp(trim(order_timestamp))"),
                ),
            )
            .withColumn("quantity_parsed", F.expr("try_cast(trim(quantity) as int)"))
            .withColumn("unit_price_parsed", F.expr("try_cast(trim(unit_price) as double)"))
            .withColumn("discount_pct_raw", discount_pct_raw)
            .withColumn("discount_pct_parsed", F.expr("try_cast(discount_pct_raw as double)"))
        )

        corrupt_reason = (
            F.when(F.col("_corrupt_record").isNotNull(), F.lit("malformed_csv_record"))
            if has_corrupt_col
            else F.lit(None).cast("string")
        )

        reasons = F.array_compact(
            F.array(
                corrupt_reason,
                F.when(F.col("order_id_clean").isNull(), F.lit("missing_order_id")),
                F.when(F.col("customer_id_clean").isNull(), F.lit("missing_customer_id")),
                F.when(F.col("product_id_clean").isNull(), F.lit("missing_product_id")),
                F.when(F.col("order_ts_parsed").isNull(), F.lit("invalid_or_missing_timestamp")),
                F.when(
                    F.col("quantity_parsed").isNull() | (F.col("quantity_parsed") <= 0),
                    F.lit("invalid_quantity"),
                ),
                F.when(
                    F.col("unit_price_parsed").isNull()
                    | F.isnan(F.col("unit_price_parsed"))
                    | (~F.col("unit_price_parsed").between(0.000001, 1e12)),
                    F.lit("invalid_unit_price"),
                ),
                F.when(
                    F.col("discount_pct_parsed").isNull()
                    | F.isnan(F.col("discount_pct_parsed"))
                    | (F.col("discount_pct_parsed") < 0.0)
                    | (F.col("discount_pct_parsed") > 100.0),
                    F.lit("invalid_discount_pct"),
                ),
                F.when(
                    F.col("order_status_clean").isNull()
                    | (~F.col("order_status_clean").isin(*VALID_ORDER_STATUSES)),
                    F.lit("invalid_order_status"),
                ),
                F.when(
                    F.col("currency_clean").isNull()
                    | (~F.col("currency_clean").isin(*VALID_CURRENCIES)),
                    F.lit("invalid_currency"),
                ),
            )
        )

        evaluated = normalized.withColumn("_quarantine_reasons", reasons).withColumn(
            "_is_valid", F.size(F.col("_quarantine_reasons")) == 0
        )
        evaluated.persist(StorageLevel.MEMORY_AND_DISK)

        quarantine_df = evaluated.filter(~F.col("_is_valid")).select(
            "order_id",
            "customer_id",
            "order_timestamp",
            "product_id",
            "product_name",
            "category",
            "quantity",
            "unit_price",
            "discount_pct",
            "currency",
            "order_status",
            "country",
            "region",
            "_batch_id",
            "_source_file",
            "_ingested_at",
            F.concat_ws("; ", F.col("_quarantine_reasons")).alias("_quarantine_reason"),
        )
        quarantine_df.write.mode("overwrite").parquet(quarantine_uri)
        quarantine_count = quarantine_df.count()

        valid_df = evaluated.filter(F.col("_is_valid"))
        dedup_window = Window.partitionBy("order_id_clean").orderBy(
            F.col("order_ts_parsed").desc(),
            F.col("_ingested_at").desc(),
        )
        silver_df = (
            valid_df.withColumn("_rn", F.row_number().over(dedup_window))
            .filter(F.col("_rn") == 1)
            .select(
                F.col("order_id_clean").alias("order_id"),
                F.col("customer_id_clean").alias("customer_id"),
                F.col("order_ts_parsed").alias("order_timestamp"),
                F.to_date(F.col("order_ts_parsed")).alias("order_date"),
                F.col("product_id_clean").alias("product_id"),
                F.coalesce(F.col("product_name_clean"), F.lit("Unknown Product")).alias(
                    "product_name"
                ),
                F.coalesce(F.col("category_clean"), F.lit("Uncategorized")).alias("category"),
                F.col("quantity_parsed").alias("quantity"),
                F.round(F.col("unit_price_parsed"), 2).alias("unit_price"),
                F.round(F.col("discount_pct_parsed"), 2).alias("discount_pct"),
                F.round(F.col("quantity_parsed") * F.col("unit_price_parsed"), 2).alias(
                    "gross_amount"
                ),
                F.round(
                    F.col("quantity_parsed")
                    * F.col("unit_price_parsed")
                    * (F.col("discount_pct_parsed") / 100.0),
                    2,
                ).alias("discount_amount"),
                F.round(
                    (F.col("quantity_parsed") * F.col("unit_price_parsed"))
                    * (1.0 - (F.col("discount_pct_parsed") / 100.0)),
                    2,
                ).alias("net_amount"),
                F.col("currency_clean").alias("currency"),
                F.coalesce(F.col("payment_method_clean"), F.lit("UNKNOWN")).alias(
                    "payment_method"
                ),
                F.col("order_status_clean").alias("order_status"),
                F.coalesce(F.col("country_clean"), F.lit("UNKNOWN")).alias("country"),
                F.coalesce(F.col("region_clean"), F.lit("UNKNOWN")).alias("region"),
                F.col("_batch_id"),
                F.col("_source_file"),
                F.col("_ingested_at"),
                F.current_timestamp().alias("_cleaned_at"),
            )
        )
        silver_df.persist(StorageLevel.MEMORY_AND_DISK)
        silver_df.write.mode("overwrite").parquet(silver_uri)
        silver_count = silver_df.count()

        is_recognized = ~F.col("order_status").isin(*EXCLUDED_REVENUE_STATUSES)
        active_orders = silver_df.filter(is_recognized)

        daily_revenue = (
            silver_df.groupBy("order_date", "currency")
            .agg(
                F.count("order_id").alias("total_orders"),
                F.sum(F.when(is_recognized, 1).otherwise(0)).alias("recognized_orders"),
                F.sum(F.when(F.col("order_status") == "COMPLETED", 1).otherwise(0)).alias(
                    "completed_orders"
                ),
                F.sum(F.when(~is_recognized, 1).otherwise(0)).alias(
                    "cancelled_or_returned_orders"
                ),
                F.coalesce(
                    F.sum(F.when(is_recognized, F.col("quantity")).otherwise(0)), F.lit(0)
                ).alias("total_units"),
                F.round(
                    F.coalesce(
                        F.sum(F.when(is_recognized, F.col("gross_amount")).otherwise(0.0)),
                        F.lit(0.0),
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
                        F.sum(F.when(is_recognized, F.col("net_amount")).otherwise(0.0)),
                        F.lit(0.0),
                    ),
                    2,
                ).alias("net_revenue"),
                F.round(
                    F.coalesce(F.avg(F.when(is_recognized, F.col("net_amount"))), F.lit(0.0)),
                    2,
                ).alias("avg_order_value"),
            )
            .orderBy("order_date", "currency")
        )

        category_perf = (
            silver_df.groupBy("category", "currency")
            .agg(
                F.count("order_id").alias("total_orders"),
                F.sum(F.when(is_recognized, 1).otherwise(0)).alias("recognized_orders"),
                F.coalesce(
                    F.sum(F.when(is_recognized, F.col("quantity")).otherwise(0)), F.lit(0)
                ).alias("total_units"),
                F.round(
                    F.coalesce(
                        F.sum(F.when(is_recognized, F.col("gross_amount")).otherwise(0.0)),
                        F.lit(0.0),
                    ),
                    2,
                ).alias("gross_revenue"),
                F.round(
                    F.coalesce(
                        F.sum(F.when(is_recognized, F.col("net_amount")).otherwise(0.0)),
                        F.lit(0.0),
                    ),
                    2,
                ).alias("net_revenue"),
                F.round(
                    F.coalesce(F.avg(F.when(is_recognized, F.col("unit_price"))), F.lit(0.0)),
                    2,
                ).alias("avg_unit_price"),
                F.sum(F.when(~is_recognized, 1).otherwise(0)).alias("return_or_cancel_count"),
            )
            .orderBy("currency", F.col("net_revenue").desc())
        )

        regional_sales = (
            active_orders.groupBy("region", "country", "currency")
            .agg(
                F.count("order_id").alias("total_orders"),
                F.countDistinct("customer_id").alias("unique_customers"),
                F.round(F.sum("net_amount"), 2).alias("net_revenue"),
                F.round(F.avg("net_amount"), 2).alias("avg_order_value"),
            )
            .orderBy("currency", F.col("net_revenue").desc())
        )

        customer_ltv = (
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

        gold_base = gold_uri.rstrip("/")
        gold_targets = {
            "daily_revenue": daily_revenue,
            "category_performance": category_perf,
            "regional_sales": regional_sales,
            "customer_ltv_summary": customer_ltv,
        }
        gold_counts: dict[str, int] = {}
        gold_paths: dict[str, str] = {}
        for table_name, df in gold_targets.items():
            # Canonical Gold path: gold/<table_name>/<batch_id>/
            dest = f"{gold_base}/{table_name}/{batch_id}"
            df.write.mode("overwrite").parquet(dest)
            gold_counts[table_name] = df.count()
            gold_paths[table_name] = dest

        return {
            "batch_id": batch_id,
            "execution_mode": execution_mode,
            "bronze_rows": bronze_count,
            "silver_rows": silver_count,
            "quarantine_rows": quarantine_count,
            "gold_daily_revenue_rows": gold_counts["daily_revenue"],
            "gold_category_rows": gold_counts["category_performance"],
            "gold_regional_rows": gold_counts["regional_sales"],
            "gold_customer_ltv_rows": gold_counts["customer_ltv_summary"],
            "gold_paths": gold_paths,
        }
    finally:
        if silver_df is not None:
            silver_df.unpersist()
        if evaluated is not None:
            evaluated.unpersist()
        bronze_df.unpersist()


def main() -> None:
    """AWS Glue 5.0 runtime entrypoint using GlueContext and Job."""
    from awsglue.context import GlueContext
    from awsglue.job import Job
    from awsglue.utils import getResolvedOptions
    from pyspark.context import SparkContext

    args = getResolvedOptions(
        sys.argv,
        [
            "JOB_NAME",
            "S3_INPUT_URI",
            "S3_BRONZE_URI",
            "S3_SILVER_URI",
            "S3_QUARANTINE_URI",
            "S3_GOLD_URI",
            "BATCH_ID",
        ],
    )
    sc = SparkContext()
    glue_context = GlueContext(sc)
    spark = glue_context.spark_session
    job = Job(glue_context)
    job.init(args["JOB_NAME"], args)

    run_medallion_etl(
        spark=spark,
        input_uri=args["S3_INPUT_URI"],
        bronze_uri=args["S3_BRONZE_URI"],
        silver_uri=args["S3_SILVER_URI"],
        quarantine_uri=args["S3_QUARANTINE_URI"],
        gold_uri=args["S3_GOLD_URI"],
        batch_id=args["BATCH_ID"],
        execution_mode="aws_glue",
    )
    job.commit()


if __name__ == "__main__":
    main()
