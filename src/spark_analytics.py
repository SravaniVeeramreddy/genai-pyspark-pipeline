from __future__ import annotations

import argparse
import logging
from pathlib import Path
from typing import Dict

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.config import PROCESSED_DATA_DIR, RAW_DATA_DIR, configure_logging

logger = logging.getLogger(__name__)


class SalesAnalytics:
    """Provide reusable PySpark analytics for e-commerce sales data."""

    def create_spark_session(self, app_name: str = "sales-analytics") -> SparkSession:
        """Create a local Spark session with memory and optimization settings."""
        return (
            SparkSession.builder.master("local[*]")
            .appName(app_name)
            .config("spark.driver.memory", "4g")
            .config("spark.executor.memory", "4g")
            .config("spark.sql.adaptive.enabled", "true")
            .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
            .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )

    def load_parquet(self, path: str | Path) -> DataFrame:
        """Load a parquet file into a Spark DataFrame."""
        return self.create_spark_session().read.parquet(str(path))

    def top_customers_by_revenue(self, orders_df: DataFrame, products_df: DataFrame, n: int = 10) -> DataFrame:
        """Return the top N customers by total revenue based on joined sales data."""
        joined_df = self._prepare_sales_frame(orders_df, products_df)
        return (
            joined_df.groupBy("customer_id")
            .agg(F.round(F.sum("revenue"), 2).alias("total_spend"))
            .orderBy(F.desc("total_spend"))
            .limit(n)
        )

    def sales_by_category(self, orders_df: DataFrame, products_df: DataFrame) -> DataFrame:
        """Aggregate revenue and unit sales by product category."""
        joined_df = self._prepare_sales_frame(orders_df, products_df)
        return (
            joined_df.groupBy("category")
            .agg(
                F.round(F.sum("revenue"), 2).alias("total_revenue"),
                F.sum("quantity").alias("units_sold"),
            )
            .orderBy(F.desc("total_revenue"))
        )

    def monthly_trends(self, orders_df: DataFrame, products_df: DataFrame) -> DataFrame:
        """Calculate month-over-month revenue growth percentage for sales data."""
        joined_df = self._prepare_sales_frame(orders_df, products_df)
        monthly_sales = (
            joined_df.withColumn("order_month", F.date_format(F.col("order_date"), "yyyy-MM"))
            .groupBy("order_month")
            .agg(F.round(F.sum("revenue"), 2).alias("monthly_revenue"))
            .orderBy("order_month")
        )

        window_spec = Window.orderBy("order_month")
        return (
            monthly_sales.withColumn("previous_month_revenue", F.lag("monthly_revenue").over(window_spec))
            .withColumn(
                "growth_pct",
                F.when(
                    (F.col("previous_month_revenue").isNull()) | (F.col("previous_month_revenue") == 0),
                    F.lit(None),
                ).otherwise(F.round(((F.col("monthly_revenue") - F.col("previous_month_revenue")) / F.col("previous_month_revenue")) * 100, 2)),
            )
            .select("order_month", "monthly_revenue", "growth_pct")
        )

    def _prepare_sales_frame(self, orders_df: DataFrame, products_df: DataFrame) -> DataFrame:
        """Join orders with products and normalize the revenue and quantity fields."""
        orders = (
            orders_df.withColumn("order_date", F.to_date(F.col("order_date")))
            .withColumn("quantity", F.col("quantity").cast("int"))
            .withColumn("unit_price", F.col("unit_price").cast("double"))
        )

        revenue_expr = F.coalesce(F.col("order_amount"), F.col("quantity") * F.col("unit_price"))
        return (
            orders.join(products_df, "product_id")
            .withColumn("revenue", F.round(revenue_expr.cast("double"), 2))
            .select("customer_id", "product_id", "category", "order_date", "quantity", "revenue")
        )


# Compatibility helpers for the existing project entrypoints.
def build_spark_session(app_name: str = "ecommerce-analytics") -> SparkSession:
    """Create a Spark session using the analytics class."""
    return SalesAnalytics().create_spark_session(app_name=app_name)


def _ensure_required_files(raw_dir: Path) -> None:
    """Confirm the expected raw CSV files exist before loading them."""
    required_files = ["customers.csv", "products.csv", "orders.csv"]
    missing = [name for name in required_files if not (raw_dir / name).exists()]
    if missing:
        raise FileNotFoundError(f"Missing required input files in {raw_dir}: {', '.join(missing)}")


def load_data(spark: SparkSession, raw_dir: Path) -> Dict[str, DataFrame]:
    """Load customer, product, and order data into Spark DataFrames."""
    _ensure_required_files(raw_dir)

    customers = spark.read.option("header", True).option("inferSchema", True).csv(str(raw_dir / "customers.csv"))
    products = spark.read.option("header", True).option("inferSchema", True).csv(str(raw_dir / "products.csv"))
    orders = spark.read.option("header", True).option("inferSchema", True).csv(str(raw_dir / "orders.csv"))

    orders = (
        orders.withColumn("order_date", F.to_date(F.col("order_date")))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("order_amount", F.round(F.col("quantity") * F.col("unit_price"), 2))
    )

    return {"customers": customers, "products": products, "orders": orders}


def compute_business_insights(
    spark: SparkSession,
    raw_dir: Path = RAW_DATA_DIR,
    output_dir: Path = PROCESSED_DATA_DIR,
) -> Dict[str, Path]:
    """Create business insight datasets and write them to disk."""
    configure_logging()
    datasets = load_data(spark, raw_dir)
    customers = datasets["customers"]
    products = datasets["products"]
    orders = datasets["orders"]

    monthly_revenue = (
        orders.groupBy(F.year("order_date").alias("year"), F.month("order_date").alias("month"))
        .agg(F.round(F.sum("order_amount"), 2).alias("revenue"))
        .orderBy("year", "month")
    )

    top_products = (
        orders.join(products, "product_id")
        .groupBy("product_name")
        .agg(
            F.round(F.sum("order_amount"), 2).alias("revenue"),
            F.countDistinct("order_id").alias("order_count"),
        )
        .orderBy(F.desc("revenue"))
        .limit(10)
    )

    customer_segments = (
        customers.groupBy("segment")
        .agg(F.count("*").alias("customer_count"))
        .orderBy("segment")
    )

    order_status_summary = (
        orders.groupBy("status")
        .agg(F.count("*").alias("order_count"))
        .orderBy(F.desc("order_count"))
    )

    output_dir.mkdir(parents=True, exist_ok=True)
    output_paths: Dict[str, Path] = {}

    for name, frame in {
        "monthly_revenue": monthly_revenue,
        "top_products": top_products,
        "customer_segments": customer_segments,
        "order_status_summary": order_status_summary,
    }.items():
        target_path = output_dir / f"{name}.csv"
        target_path.parent.mkdir(parents=True, exist_ok=True)
        frame.toPandas().to_csv(target_path, index=False)
        output_paths[name] = target_path
        logger.info("Wrote %s to %s", name, target_path)

    return output_paths


def main() -> None:
    """Run the analytics pipeline end-to-end from the command line."""
    parser = argparse.ArgumentParser(description="Run the e-commerce PySpark analytics pipeline")
    parser.add_argument("--raw-dir", type=Path, default=RAW_DATA_DIR, help="Directory containing raw CSV input files")
    parser.add_argument("--output-dir", type=Path, default=PROCESSED_DATA_DIR, help="Directory for analytics outputs")
    parser.add_argument("--app-name", default="ecommerce-analytics", help="Spark application name")
    args = parser.parse_args()

    spark = build_spark_session(args.app_name)
    try:
        compute_business_insights(spark=spark, raw_dir=args.raw_dir, output_dir=args.output_dir)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
