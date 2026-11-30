"""Analytics summary service aggregating Gold and Quality metrics."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow as pa
from pyspark.sql import SparkSession

from datapilot.core.config import AppSettings
from datapilot.core.logging import get_logger
from datapilot.metadata.store import MetadataStore
from datapilot.schemas.api import AnalyticsSummaryResponse
from datapilot.schemas.domain import PipelineRunRecord
from datapilot.services.pipeline_service import dataframe_to_json_records
from datapilot.spark_session import spark_session_context

logger = get_logger("datapilot.services.analytics")


class AnalyticsService:
    """Builds business and operational analytics summaries from Gold Parquet tables."""

    def __init__(
        self,
        settings: AppSettings,
        metadata_store: MetadataStore,
        spark: SparkSession | None = None,
    ) -> None:
        self.settings = settings
        self.metadata_store = metadata_store
        self.spark = spark

    def _select_target_run(self, run_id: str | None) -> PipelineRunRecord | None:
        if run_id is not None:
            return self.metadata_store.get_run(run_id)
        runs = self.metadata_store.list_runs(limit=50)
        for run in runs:
            if "gold_daily_revenue" in run.layers:
                return run
        return runs[0] if runs else None

    def get_summary(self, run_id: str | None = None) -> AnalyticsSummaryResponse:
        """Aggregate revenue, category, regional, customer LTV, and quality metrics."""
        target = self._select_target_run(run_id)
        if target is None:
            return AnalyticsSummaryResponse(
                execution_mode=self.settings.effective_mode,
                pipeline_status="NO_RUNS",
            )

        report = self.metadata_store.get_quality_report(target.run_id)
        bronze_rows = (
            report.total_bronze_rows
            if report is not None
            else (target.layers["bronze"].row_count if "bronze" in target.layers else 0)
        )
        valid_rows = (
            report.valid_silver_rows
            if report is not None
            else (target.layers["silver"].row_count if "silver" in target.layers else 0)
        )
        rejected_rows = (
            report.quarantined_rows
            if report is not None
            else (target.layers["quarantine"].row_count if "quarantine" in target.layers else 0)
        )
        duplicate_rows = report.duplicate_rows_removed if report is not None else 0
        quality_score = report.quality_score if report is not None else 0.0

        gold_specs = [
            ("gold_daily_revenue", "daily_revenue", 1000),
            ("gold_category_performance", "category_performance", 500),
            ("gold_regional_sales", "regional_sales", 500),
            ("gold_customer_ltv_summary", "customer_ltv_summary", 200),
        ]
        # Read separated analytics JSON sidecars under reports/analytics/<batch_id>/ first;
        # otherwise read pure Parquet files cleanly via PyArrow or Spark (never mixing sidecars into Parquet).
        loaded_gold: dict[str, list] = {}
        missing_for_spark: list[tuple[str, list[Path], int]] = []
        analytics_sidecar_dir = self.settings.local.reports_dir / "analytics" / target.batch_id
        for key, tname, lim in gold_specs:
            layer = target.layers.get(key)
            if layer is None:
                loaded_gold[key] = []
                continue
            lpath = Path(layer.path)
            sidecar = analytics_sidecar_dir / f"{tname}.json"
            if sidecar.exists():
                try:
                    loaded_gold[key] = json.loads(sidecar.read_text(encoding="utf-8"))[:lim]
                    continue
                except (OSError, ValueError, TypeError) as exc:
                    logger.warning("Failed reading Gold sidecar %s: %s", sidecar, exc)

            parquet_files = sorted(lpath.glob("*.parquet")) if lpath.is_dir() else [lpath]
            if not lpath.exists() or not parquet_files:
                loaded_gold[key] = []
                continue

            try:
                import pandas as pd

                df = pd.read_parquet([str(p) for p in parquet_files]).head(lim)
                loaded_gold[key] = dataframe_to_json_records(df)
            except (OSError, ValueError):
                missing_for_spark.append((key, parquet_files, lim))
            except (RuntimeError, TypeError, KeyError, ImportError, pa.ArrowException) as exc:
                logger.warning("Unexpected error reading Gold Parquet %s: %s", lpath, exc)
                loaded_gold[key] = []

        if missing_for_spark:
            try:
                with spark_session_context(
                    self.settings,
                    app_name_suffix="analytics-summary",
                    existing_spark=self.spark,
                ) as active_spark:
                    for key, pfiles, lim in missing_for_spark:
                        df = (
                            active_spark.read.parquet(*[str(p) for p in pfiles])
                            .limit(lim)
                            .toPandas()
                        )
                        loaded_gold[key] = dataframe_to_json_records(df)
            except Exception:
                logger.exception("Spark fallback failed while reading Gold analytics")
                for key, _, _ in missing_for_spark:
                    loaded_gold.setdefault(key, [])

        daily_rev = loaded_gold.get("gold_daily_revenue", [])
        category_perf = loaded_gold.get("gold_category_performance", [])
        regional_sales = loaded_gold.get("gold_regional_sales", [])
        top_customers = loaded_gold.get("gold_customer_ltv_summary", [])

        # Aggregate currency totals strictly per distinct currency — never combine currencies!
        by_currency: dict[str, dict[str, float | int | str]] = {}
        for row in daily_rev:
            curr = str(row.get("currency") or "UNKNOWN").upper()
            bucket = by_currency.setdefault(
                curr,
                {
                    "currency": curr,
                    "total_orders": 0,
                    "recognized_orders": 0,
                    "completed_orders": 0,
                    "cancelled_or_returned_orders": 0,
                    "total_units": 0,
                    "gross_revenue": 0.0,
                    "total_discounts": 0.0,
                    "net_revenue": 0.0,
                    "avg_order_value": 0.0,
                },
            )
            bucket["total_orders"] = int(bucket["total_orders"]) + int(row.get("total_orders") or 0)
            rec_orders = int(
                row["recognized_orders"]
                if "recognized_orders" in row and row["recognized_orders"] is not None
                else (row.get("total_orders") or 0)
            )
            bucket["recognized_orders"] = int(bucket["recognized_orders"]) + rec_orders
            bucket["completed_orders"] = int(bucket["completed_orders"]) + int(
                row.get("completed_orders") or 0
            )
            bucket["cancelled_or_returned_orders"] = int(
                bucket["cancelled_or_returned_orders"]
            ) + int(row.get("cancelled_or_returned_orders") or 0)
            bucket["total_units"] = int(bucket["total_units"]) + int(row.get("total_units") or 0)
            bucket["gross_revenue"] = float(bucket["gross_revenue"]) + float(
                row.get("gross_revenue") or 0.0
            )
            bucket["total_discounts"] = float(bucket["total_discounts"]) + float(
                row.get("total_discounts") or 0.0
            )
            bucket["net_revenue"] = float(bucket["net_revenue"]) + float(
                row.get("net_revenue") or 0.0
            )

        currency_totals: list[dict[str, object]] = []
        for curr in sorted(by_currency):
            bucket = by_currency[curr]
            rec_cnt = int(bucket["recognized_orders"])
            net_val = round(float(bucket["net_revenue"]), 2)
            bucket["gross_revenue"] = round(float(bucket["gross_revenue"]), 2)
            bucket["total_discounts"] = round(float(bucket["total_discounts"]), 2)
            bucket["net_revenue"] = net_val
            bucket["avg_order_value"] = round(net_val / rec_cnt, 2) if rec_cnt > 0 else 0.0
            currency_totals.append(bucket)

        currencies = [str(item["currency"]) for item in currency_totals]
        multi_currency = len(currencies) > 1
        primary_currency = currencies[0] if len(currencies) == 1 else None

        if len(currency_totals) == 1:
            single = currency_totals[0]
            total_gross: float | None = float(single["gross_revenue"])
            total_net: float | None = float(single["net_revenue"])
            total_discounts: float | None = float(single["total_discounts"])
            avg_order_value: float | None = float(single["avg_order_value"])
        else:
            # Never sum or average raw values across multiple currencies
            total_gross = None
            total_net = None
            total_discounts = None
            avg_order_value = None

        return AnalyticsSummaryResponse(
            run_id=target.run_id,
            has_data=len(daily_rev) > 0,
            execution_mode=target.effective_mode,
            pipeline_status=target.status,
            total_records_processed=bronze_rows,
            valid_records=valid_rows,
            rejected_records=rejected_rows,
            duplicate_records=duplicate_rows,
            data_quality_score=quality_score,
            multi_currency=multi_currency,
            primary_currency=primary_currency,
            currencies=currencies,
            currency_totals=currency_totals,
            total_gross_revenue=total_gross,
            total_net_revenue=total_net,
            total_discounts=total_discounts,
            avg_order_value=avg_order_value,
            daily_revenue=daily_rev,
            category_performance=category_perf,
            regional_sales=regional_sales,
            top_customers=top_customers,
        )
