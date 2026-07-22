from __future__ import annotations

from pathlib import Path

from src.data_generator import generate_all_datasets
from src.spark_analytics import build_spark_session, compute_business_insights


def test_generate_all_datasets_creates_csv_files(tmp_path: Path) -> None:
    """Ensure synthetic datasets are generated successfully."""
    output_paths = generate_all_datasets(raw_dir=tmp_path, customers=20, products=10, orders=50)

    assert output_paths["customers"].exists()
    assert output_paths["products"].exists()
    assert output_paths["orders"].exists()


def test_compute_business_insights_writes_output_files(tmp_path: Path) -> None:
    """Ensure analytics outputs are produced as CSV files."""
    generate_all_datasets(raw_dir=tmp_path, customers=20, products=10, orders=50)
    spark = build_spark_session(app_name="test-ecommerce-analytics")
    try:
        output_paths = compute_business_insights(spark=spark, raw_dir=tmp_path, output_dir=tmp_path / "processed")
    finally:
        spark.stop()

    assert (tmp_path / "processed" / "monthly_revenue.csv").exists()
    assert (tmp_path / "processed" / "top_products.csv").exists()
    assert (tmp_path / "processed" / "customer_segments.csv").exists()
    assert (tmp_path / "processed" / "order_status_summary.csv").exists()
    assert set(output_paths.keys()) == {"monthly_revenue", "top_products", "customer_segments", "order_status_summary"}
