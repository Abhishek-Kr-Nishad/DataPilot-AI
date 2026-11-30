"""Tests for AWS S3 storage backend (with botocore Stubber), Athena DDL, and Glue ETL script."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import boto3
import pytest
from botocore.stub import ANY, Stubber
from pyspark.sql import SparkSession

from datapilot.config import AWSDeploymentConfig, load_settings
from datapilot.data_generator import generate_ecommerce_dataset
from datapilot.metadata.models import LayerMetrics, PipelineRunRecord
from datapilot.storage.s3_storage import (
    AWSIntegrationError,
    S3StorageBackend,
    sync_run_artifacts_to_s3,
)


def _load_glue_module():
    glue_path = Path(__file__).resolve().parents[1] / "aws" / "glue_etl_job.py"
    spec = importlib.util.spec_from_file_location("glue_etl_job", glue_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _load_ddl_module():
    ddl_path = Path(__file__).resolve().parents[1] / "aws" / "glue_catalog_ddl.py"
    spec = importlib.util.spec_from_file_location("glue_catalog_ddl", ddl_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_s3_backend_requires_bucket() -> None:
    cfg = AWSDeploymentConfig(s3_bucket=None)
    with pytest.raises(AWSIntegrationError):
        S3StorageBackend.from_aws_config(cfg)


def test_s3_upload_and_sync_with_botocore_stubber(tmp_path: Path) -> None:
    s3_client = boto3.client(
        "s3",
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    stubber = Stubber(s3_client)

    raw_csv = tmp_path / "orders.csv"
    raw_csv.write_text("order_id,unit_price\nORD-1,10.0\n", encoding="utf-8")
    bronze_dir = tmp_path / "bronze"
    bronze_dir.mkdir()
    (bronze_dir / "part-000.parquet").write_bytes(b"PAR1")
    # Spark metadata/checksum & JSON sidecars must be skipped during S3 sync
    (bronze_dir / "_SUCCESS").write_text("", encoding="utf-8")
    (bronze_dir / "._SUCCESS.crc").write_bytes(b"\x00")
    (bronze_dir / ".part-000.parquet.crc").write_bytes(b"\x00")
    (bronze_dir / "_daily_revenue_summary.json").write_text("[]", encoding="utf-8")

    gold_dir = tmp_path / "gold" / "daily_revenue" / "batch1"
    gold_dir.mkdir(parents=True)
    (gold_dir / "part-000.parquet").write_bytes(b"PAR1")
    (gold_dir / "_SUCCESS").write_text("", encoding="utf-8")

    stubber.add_response("head_bucket", {}, {"Bucket": "my-test-bucket"})
    stubber.add_response(
        "put_object",
        {},
        {"Bucket": "my-test-bucket", "Key": "datapilot-ai/raw/batch1/orders.csv", "Body": ANY},
    )
    stubber.add_response(
        "put_object",
        {},
        {
            "Bucket": "my-test-bucket",
            "Key": "datapilot-ai/bronze/batch1/part-000.parquet",
            "Body": ANY,
        },
    )
    stubber.add_response(
        "put_object",
        {},
        {
            "Bucket": "my-test-bucket",
            "Key": "datapilot-ai/gold/daily_revenue/batch1/part-000.parquet",
            "Body": ANY,
        },
    )

    backend = S3StorageBackend(
        bucket="my-test-bucket", prefix="datapilot-ai", s3_client=s3_client
    )
    settings = load_settings(project_root=tmp_path)
    run_record = PipelineRunRecord(
        run_id="run_aws_1",
        batch_id="batch1",
        status="SUCCESS",
        requested_mode="aws",
        effective_mode="aws",
        source_file=str(raw_csv),
        layers={
            "bronze": LayerMetrics(layer="bronze", path=str(bronze_dir), row_count=1, column_count=2),
            "gold_daily_revenue": LayerMetrics(
                layer="gold.daily_revenue", path=str(gold_dir), row_count=1, column_count=2
            ),
        },
    )

    with stubber:
        synced = sync_run_artifacts_to_s3(settings, run_record, s3_backend=backend)
        stubber.assert_no_pending_responses()

    assert synced.aws_synced is True
    assert synced.layers["bronze"].s3_uri == "s3://my-test-bucket/datapilot-ai/bronze/batch1"
    assert (
        synced.layers["gold_daily_revenue"].s3_uri
        == "s3://my-test-bucket/datapilot-ai/gold/daily_revenue/batch1"
    )


def test_athena_ddl_rendering_and_execution_stub() -> None:
    import json

    repo_root = Path(__file__).resolve().parents[1]
    deploy_cfg = json.loads((repo_root / "aws" / "deploy_config.example.json").read_text(encoding="utf-8"))
    assert deploy_cfg["glue"]["glue_version"] == "5.0"
    assert deploy_cfg["glue"]["spark_version"] == "3.5"

    ddl_mod = _load_ddl_module()
    stmts = ddl_mod.render_athena_ddl_statements("datapilot_db", "s3://demo-bucket/datapilot-ai")
    assert len(stmts) == 8
    assert "s3://demo-bucket/datapilot-ai/bronze/" in stmts[1]
    assert "s3://demo-bucket/datapilot-ai/silver/" in stmts[2]
    assert "s3://demo-bucket/datapilot-ai/quarantine/" in stmts[3]
    assert "s3://demo-bucket/datapilot-ai/gold/daily_revenue/" in stmts[4]
    assert "s3://demo-bucket/datapilot-ai/gold/category_performance/" in stmts[5]
    assert "s3://demo-bucket/datapilot-ai/gold/regional_sales/" in stmts[6]
    assert "s3://demo-bucket/datapilot-ai/gold/customer_ltv_summary/" in stmts[7]
    # Ensure SQL files & Glue DDL align on all 17 quarantine columns and canonical paths
    q_sql = (repo_root / "sql" / "athena" / "03_silver_orders.sql").read_text(encoding="utf-8")
    g_sql = (repo_root / "sql" / "athena" / "04_gold_tables.sql").read_text(encoding="utf-8")
    assert "_quarantine_reason string" in q_sql and "discount_pct string" in q_sql
    assert "discount_pct string" in stmts[3] and "payment_method" not in stmts[3]
    for suffix in (
        "gold/daily_revenue/",
        "gold/category_performance/",
        "gold/regional_sales/",
        "gold/customer_ltv_summary/",
    ):
        assert suffix in g_sql

    athena_client = boto3.client(
        "athena",
        region_name="us-east-1",
        aws_access_key_id="test",
        aws_secret_access_key="test",
    )
    stubber = Stubber(athena_client)
    for i in range(8):
        stubber.add_response(
            "start_query_execution",
            {"QueryExecutionId": f"qid-{i}"},
            {
                "QueryString": ANY,
                "QueryExecutionContext": {"Database": "datapilot_db"},
                "ResultConfiguration": {"OutputLocation": "s3://demo-bucket/athena-results/"},
            },
        )

    cfg = AWSDeploymentConfig(
        region="us-east-1",
        s3_bucket="demo-bucket",
        s3_prefix="datapilot-ai",
        glue_database="datapilot_db",
        athena_output_location="s3://demo-bucket/athena-results/",
    )
    with stubber:
        qids = ddl_mod.execute_athena_ddl(cfg, athena_client=athena_client)
        stubber.assert_no_pending_responses()
    assert len(qids) == 8


def test_glue_etl_job_transform_compatibility(spark_session: SparkSession, tmp_path: Path) -> None:
    from datapilot.data_generator import EXPECTED_RAW_COLUMNS
    from datapilot.pipeline.schemas import QUARANTINE_COLUMNS

    glue_mod = _load_glue_module()
    raw_csv = generate_ecommerce_dataset(tmp_path / "orders.csv", num_rows=40, seed=9, scenario="clean")

    summary = glue_mod.run_medallion_etl(
        spark=spark_session,
        input_uri=str(raw_csv),
        bronze_uri=str(tmp_path / "bronze" / "glue-test-batch"),
        silver_uri=str(tmp_path / "silver" / "glue-test-batch"),
        quarantine_uri=str(tmp_path / "quarantine" / "glue-test-batch"),
        gold_uri=str(tmp_path / "gold"),
        batch_id="glue-test-batch",
        execution_mode="local_glue_test",
    )
    assert summary["bronze_rows"] == 40
    assert summary["silver_rows"] == 40
    assert summary["quarantine_rows"] == 0
    assert summary["gold_daily_revenue_rows"] >= 1
    assert summary["gold_category_rows"] >= 1
    assert summary["gold_regional_rows"] >= 1
    assert summary["gold_customer_ltv_rows"] >= 1
    assert (tmp_path / "gold" / "daily_revenue" / "glue-test-batch").exists()
    assert (tmp_path / "gold" / "customer_ltv_summary" / "glue-test-batch").exists()

    # Verify Glue handles malformed timestamps, '%' discounts, CANCELLED orders & 17-col quarantine
    bad_csv = tmp_path / "glue_edge.csv"
    header = ",".join(EXPECTED_RAW_COLUMNS)
    bad_csv.write_text(
        f"{header}\n"
        "ORD-1,CUST-1,2026-01-01 09:00:00,PROD-1,Headphones,Electronics,1,100.00,10,USD,CARD,COMPLETED,US,US-East\n"
        "ORD-2,CUST-1,2026-01-01 10:00:00,PROD-1,Headphones,Electronics,1,500.00,0,USD,CARD,CANCELLED,US,US-East\n"
        "ORD-3,CUST-2,BAD_TIMESTAMP,PROD-1,Headphones,Electronics,1,50.00,10%,USD,CARD,COMPLETED,US,US-East\n",
        encoding="utf-8",
    )
    edge = glue_mod.run_medallion_etl(
        spark=spark_session,
        input_uri=str(bad_csv),
        bronze_uri=str(tmp_path / "b2" / "edge1"),
        silver_uri=str(tmp_path / "s2" / "edge1"),
        quarantine_uri=str(tmp_path / "q2" / "edge1"),
        gold_uri=str(tmp_path / "g2"),
        batch_id="edge1",
    )
    assert edge["silver_rows"] == 2
    assert edge["quarantine_rows"] == 1
    q_df = spark_session.read.parquet(str(tmp_path / "q2" / "edge1"))
    assert list(q_df.columns) == QUARANTINE_COLUMNS
    q_reason = q_df.collect()[0]["_quarantine_reason"]
    assert "invalid_or_missing_timestamp" in q_reason
    assert "invalid_discount_pct" in q_reason
    g_daily = spark_session.read.parquet(str(tmp_path / "g2" / "daily_revenue" / "edge1")).collect()
    assert g_daily[0]["currency"] == "USD"
    assert g_daily[0]["net_revenue"] == 90.0  # ORD-2 CANCELLED excluded; 10% off 100 = 90
