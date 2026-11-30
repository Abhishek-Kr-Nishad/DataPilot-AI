"""Tests for Bronze, Silver, Gold PySpark transformations and data quality checks."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from datapilot.config import load_settings
from datapilot.data_generator import generate_ecommerce_dataset
from datapilot.pipeline.runner import run_pipeline


def test_clean_pipeline_end_to_end(spark_session: SparkSession, tmp_path: Path) -> None:
    settings = load_settings(project_root=tmp_path)
    raw_csv = generate_ecommerce_dataset(
        tmp_path / "data" / "raw" / "clean.csv",
        num_rows=120,
        seed=42,
        scenario="clean",
    )

    result = run_pipeline(
        settings=settings,
        raw_csv_path=raw_csv,
        scenario="clean",
        spark=spark_session,
    )
    rec = result.run_record
    assert rec.status == "SUCCESS"
    assert rec.effective_mode == "local"
    assert rec.aws_synced is False
    assert rec.layers["bronze"].row_count == 120
    assert rec.layers["silver"].row_count == 120
    assert rec.layers["quarantine"].row_count == 0
    assert "gold_daily_revenue" in rec.layers
    assert "gold_category_performance" in rec.layers
    assert "gold_regional_sales" in rec.layers
    assert "gold_customer_ltv_summary" in rec.layers
    assert result.quality_report is not None
    assert result.quality_report.overall_passed is True


def test_dirty_nulls_and_duplicates_quarantined_and_gated(
    spark_session: SparkSession, tmp_path: Path
) -> None:
    settings = load_settings(project_root=tmp_path)
    raw_csv = generate_ecommerce_dataset(
        tmp_path / "data" / "raw" / "dirty.csv",
        num_rows=100,
        seed=7,
        scenario="dirty_nulls_duplicates",
    )

    result = run_pipeline(
        settings=settings,
        raw_csv_path=raw_csv,
        scenario="dirty_nulls_duplicates",
        spark=spark_session,
    )
    rec = result.run_record
    report = result.quality_report

    assert rec.status == "QUALITY_FAILED"
    assert report is not None
    assert report.overall_passed is False
    assert report.quarantined_rows > 0
    assert report.duplicate_rows_removed > 0
    assert "gold_daily_revenue" not in rec.layers


def test_corrupt_prices_and_dates_route_safely_to_quarantine(
    spark_session: SparkSession, tmp_path: Path
) -> None:
    settings = load_settings(project_root=tmp_path)
    raw_csv = generate_ecommerce_dataset(
        tmp_path / "data" / "raw" / "corrupt.csv",
        num_rows=80,
        seed=11,
        scenario="corrupt_prices",
    )

    result = run_pipeline(
        settings=settings,
        raw_csv_path=raw_csv,
        scenario="corrupt_prices",
        spark=spark_session,
    )
    assert result.run_record.status == "QUALITY_FAILED"
    assert result.quality_report is not None
    assert result.quality_report.quarantined_rows >= 15
    assert result.quality_report.valid_silver_rows > 0


def test_schema_drift_triggers_structured_failure_and_report(
    spark_session: SparkSession, tmp_path: Path
) -> None:
    settings = load_settings(project_root=tmp_path)
    raw_csv = generate_ecommerce_dataset(
        tmp_path / "data" / "raw" / "drift.csv",
        num_rows=50,
        seed=5,
        scenario="schema_drift",
    )

    result = run_pipeline(
        settings=settings,
        raw_csv_path=raw_csv,
        scenario="schema_drift",
        spark=spark_session,
    )
    rec = result.run_record
    report = result.quality_report

    assert rec.status == "FAILED"
    assert rec.error_type == "SchemaDriftError"
    assert report is not None
    assert report.schema_valid is False
    assert "customer_id" in report.missing_columns
    assert "unit_price" in report.missing_columns
    assert "legacy_promo_flag" in report.unexpected_columns


def test_empty_file_fails_minimum_row_count_gate(
    spark_session: SparkSession, tmp_path: Path
) -> None:
    settings = load_settings(project_root=tmp_path)
    raw_csv = generate_ecommerce_dataset(
        tmp_path / "data" / "raw" / "empty.csv",
        scenario="empty_file",
    )

    result = run_pipeline(
        settings=settings,
        raw_csv_path=raw_csv,
        scenario="empty_file",
        spark=spark_session,
    )
    assert result.run_record.status == "QUALITY_FAILED"
    assert result.quality_report is not None
    assert result.quality_report.total_bronze_rows == 0
    failed = {c.check_name for c in result.quality_report.checks if not c.passed}
    assert "minimum_row_count" in failed
    assert "silver_non_empty" in failed


def test_discount_parsing_quarantine_schema_and_corrupt_csv(
    spark_session: SparkSession, tmp_path: Path
) -> None:
    from datapilot.data_generator import EXPECTED_RAW_COLUMNS
    from datapilot.pipeline.schemas import QUARANTINE_COLUMNS, validate_silver_schema

    settings = load_settings(project_root=tmp_path)
    csv_path = tmp_path / "data" / "raw" / "discount_and_corrupt.csv"
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    header = ",".join(EXPECTED_RAW_COLUMNS)
    rows = [
        # Valid 0% and 12.5% discounts -> Silver
        "ORD-1,CUST-1,2026-01-05 10:00:00,PROD-1,Headphones,Electronics,2,100.00,0,USD,CREDIT_CARD,COMPLETED,US,US-East",
        "ORD-2,CUST-2,2026-01-05 11:00:00,PROD-2,Keyboard,Electronics,1,80.00,12.5,USD,CREDIT_CARD,COMPLETED,US,US-East",
        # Null/blank discount -> must quarantine (not silently coerce to 0.0)
        "ORD-3,CUST-3,2026-01-05 12:00:00,PROD-1,Headphones,Electronics,1,50.00,,USD,CREDIT_CARD,COMPLETED,US,US-East",
        # Malformed string discount -> invalid_discount_pct
        "ORD-4,CUST-4,2026-01-05 13:00:00,PROD-1,Headphones,Electronics,1,50.00,BAD_TEXT,USD,CREDIT_CARD,COMPLETED,US,US-East",
        # Percentage with '%' sign -> invalid_discount_pct
        "ORD-5,CUST-5,2026-01-05 14:00:00,PROD-1,Headphones,Electronics,1,50.00,15%,USD,CREDIT_CARD,COMPLETED,US,US-East",
        # Out-of-range discount -> invalid_discount_pct
        "ORD-6,CUST-6,2026-01-05 15:00:00,PROD-1,Headphones,Electronics,1,50.00,120.0,USD,CREDIT_CARD,COMPLETED,US,US-East",
        # Malformed extra CSV column -> malformed_csv_record
        "ORD-7,CUST-7,2026-01-05 16:00:00,PROD-1,Headphones,Electronics,1,50.00,5.0,USD,CREDIT_CARD,COMPLETED,US,US-East,EXTRA_COL",
    ]
    csv_path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")

    result = run_pipeline(
        settings=settings,
        raw_csv_path=csv_path,
        scenario="discount_validation",
        fail_on_quality_error=False,
        spark=spark_session,
    )
    rec = result.run_record
    assert rec.layers["silver"].row_count == 2
    assert rec.layers["quarantine"].row_count == 5

    silver_df = spark_session.read.parquet(rec.layers["silver"].path)
    validate_silver_schema(silver_df)
    silver_rows = {r["order_id"]: r.asDict() for r in silver_df.collect()}
    assert set(silver_rows) == {"ORD-1", "ORD-2"}
    assert silver_rows["ORD-1"]["net_amount"] == 200.0
    assert silver_rows["ORD-2"]["discount_pct"] == 12.5
    assert silver_rows["ORD-2"]["discount_amount"] == 10.0
    assert silver_rows["ORD-2"]["net_amount"] == 70.0

    quarantine_df = spark_session.read.parquet(rec.layers["quarantine"].path)
    assert list(quarantine_df.columns) == QUARANTINE_COLUMNS
    assert len(quarantine_df.columns) == 17
    q_rows = {r["order_id"]: r.asDict() for r in quarantine_df.collect()}
    assert set(q_rows) == {"ORD-3", "ORD-4", "ORD-5", "ORD-6", "ORD-7"}
    for oid in ("ORD-3", "ORD-4", "ORD-5", "ORD-6"):
        assert "invalid_discount_pct" in q_rows[oid]["_quarantine_reason"]
    assert q_rows["ORD-4"]["discount_pct"] == "BAD_TEXT"
    assert q_rows["ORD-5"]["discount_pct"] == "15%"
    assert "malformed_csv_record" in q_rows["ORD-7"]["_quarantine_reason"]


def test_gold_currency_separation_and_cancelled_returned_exclusion(
    spark_session: SparkSession, tmp_path: Path
) -> None:
    from datapilot.data_generator import EXPECTED_RAW_COLUMNS

    settings = load_settings(project_root=tmp_path)
    csv_path = tmp_path / "data" / "raw" / "multi_currency_gold.csv"
    csv_path.parent.mkdir(parents=True, exist_ok=True)
    header = ",".join(EXPECTED_RAW_COLUMNS)
    rows = [
        # USD recognized: 100 + 50 = 150
        "ORD-U1,CUST-1,2026-01-10 09:00:00,PROD-1,Headphones,Electronics,1,100.00,0,USD,CREDIT_CARD,COMPLETED,US,US-East",
        "ORD-U2,CUST-1,2026-01-10 10:00:00,PROD-2,Keyboard,Electronics,1,50.00,0,USD,CREDIT_CARD,SHIPPED,US,US-East",
        # USD cancelled & returned -> MUST be excluded from recognized revenue & LTV
        "ORD-U3,CUST-1,2026-01-10 11:00:00,PROD-1,Headphones,Electronics,1,999.00,0,USD,CREDIT_CARD,CANCELLED,US,US-East",
        "ORD-U4,CUST-2,2026-01-10 12:00:00,PROD-1,Headphones,Electronics,1,500.00,0,USD,CREDIT_CARD,RETURNED,US,US-East",
        # EUR, GBP, INR recognized (CUST-1 also buys in EUR -> separate LTV row!)
        "ORD-E1,CUST-1,2026-01-10 13:00:00,PROD-1,Headphones,Electronics,1,200.00,0,EUR,CREDIT_CARD,COMPLETED,DE,EU-Central",
        "ORD-G1,CUST-3,2026-01-10 14:00:00,PROD-3,Jacket,Apparel,1,80.00,0,GBP,CREDIT_CARD,PROCESSING,GB,EU-West",
        "ORD-I1,CUST-4,2026-01-10 15:00:00,PROD-4,Book,Books,2,500.00,0,INR,UPI,COMPLETED,IN,AP-South",
    ]
    csv_path.write_text("\n".join([header, *rows]) + "\n", encoding="utf-8")

    result = run_pipeline(
        settings=settings,
        raw_csv_path=csv_path,
        scenario="clean",
        spark=spark_session,
    )
    rec = result.run_record
    assert rec.status == "SUCCESS"

    # Gold parquet directories must contain zero JSON sidecars
    assert not list((settings.local.gold_dir).rglob("*.json"))
    assert (settings.local.reports_dir / "analytics" / rec.batch_id / "daily_revenue.json").exists()

    daily_rows = {
        r["currency"]: r.asDict()
        for r in spark_session.read.parquet(rec.layers["gold_daily_revenue"].path).collect()
    }
    assert set(daily_rows) == {"USD", "EUR", "GBP", "INR"}
    assert daily_rows["USD"]["total_orders"] == 4
    assert daily_rows["USD"]["recognized_orders"] == 2
    assert daily_rows["USD"]["cancelled_or_returned_orders"] == 2
    assert daily_rows["USD"]["net_revenue"] == 150.0
    assert daily_rows["USD"]["avg_order_value"] == 75.0
    assert daily_rows["EUR"]["net_revenue"] == 200.0
    assert daily_rows["GBP"]["net_revenue"] == 80.0
    assert daily_rows["INR"]["net_revenue"] == 1000.0

    cat_rows = {
        (r["category"], r["currency"]): r.asDict()
        for r in spark_session.read.parquet(
            rec.layers["gold_category_performance"].path
        ).collect()
    }
    assert cat_rows[("Electronics", "USD")]["net_revenue"] == 150.0
    assert cat_rows[("Electronics", "USD")]["return_or_cancel_count"] == 2
    assert cat_rows[("Electronics", "EUR")]["net_revenue"] == 200.0
    assert cat_rows[("Books", "INR")]["net_revenue"] == 1000.0

    ltv_rows = {
        (r["customer_id"], r["currency"]): r.asDict()
        for r in spark_session.read.parquet(
            rec.layers["gold_customer_ltv_summary"].path
        ).collect()
    }
    assert ltv_rows[("CUST-1", "USD")]["lifetime_net_spend"] == 150.0
    assert ltv_rows[("CUST-1", "USD")]["order_count"] == 2
    assert ltv_rows[("CUST-1", "EUR")]["lifetime_net_spend"] == 200.0
    assert ("CUST-2", "USD") not in ltv_rows  # only had RETURNED order
