from __future__ import annotations

import logging
from pathlib import Path
from random import uniform
from typing import Dict, List, Optional

import pandas as pd
from faker import Faker

from src.config import RAW_DATA_DIR, configure_logging

logger = logging.getLogger(__name__)


def generate_customer_data(output_path: Path, n: int = 1000) -> Path:
    """Generate fake customer data and save it as a CSV file."""
    fake = Faker("en_US")
    customers: List[Dict[str, object]] = []

    for _ in range(n):
        customers.append(
            {
                "customer_id": f"CUST-{len(customers) + 1:05d}",
                "name": fake.name(),
                "email": fake.email(),
                "city": fake.city(),
                "state": fake.state_abbr(),
                "signup_date": fake.date_between(start_date="-3y", end_date="today").isoformat(),
                "segment": fake.random_element(elements=("new", "returning", "vip")),
            }
        )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    customer_df = pd.DataFrame(customers)
    customer_df.to_csv(output_path, index=False)
    logger.info("Generated %d customer records at %s", len(customer_df), output_path)
    return output_path


def generate_product_data(output_path: Path, n: int = 200) -> Path:
    """Generate fake product data and save it as a CSV file."""
    fake = Faker("en_US")
    products: List[Dict[str, object]] = []

    for _ in range(n):
        products.append(
            {
                "product_id": f"PROD-{len(products) + 1:05d}",
                "product_name": fake.catch_phrase(),
                "category": fake.random_element(elements=("Electronics", "Fashion", "Home", "Sports", "Books")),
                "brand": fake.company(),
                "price": round(uniform(10.0, 500.0), 2),
                "stock_quantity": fake.random_int(min=0, max=200),
            }
        )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    product_df = pd.DataFrame(products)
    product_df.to_csv(output_path, index=False)
    logger.info("Generated %d product records at %s", len(product_df), output_path)
    return output_path


def generate_order_data(
    output_path: Path,
    n: int = 5000,
    customer_ids: Optional[List[str]] = None,
    product_ids: Optional[List[str]] = None,
) -> Path:
    """Generate fake order transactions and save them as a CSV file."""
    fake = Faker("en_US")
    customer_ids = customer_ids or []
    product_ids = product_ids or []

    if not customer_ids or not product_ids:
        raise ValueError("customer_ids and product_ids must not be empty")

    orders: List[Dict[str, object]] = []
    for index in range(n):
        quantity = fake.random_int(min=1, max=5)
        unit_price = round(uniform(10.0, 500.0), 2)
        orders.append(
            {
                "order_id": f"ORD-{index + 1:05d}",
                "customer_id": customer_ids[index % len(customer_ids)],
                "product_id": product_ids[index % len(product_ids)],
                "order_date": fake.date_between(start_date="-1y", end_date="today").isoformat(),
                "quantity": quantity,
                "unit_price": unit_price,
                "order_amount": round(quantity * unit_price, 2),
                "status": fake.random_element(elements=("pending", "shipped", "delivered", "returned")),
            }
        )

    output_path.parent.mkdir(parents=True, exist_ok=True)
    order_df = pd.DataFrame(orders)
    order_df.to_csv(output_path, index=False)
    logger.info("Generated %d order records at %s", len(order_df), output_path)
    return output_path


def generate_all_datasets(
    raw_dir: Optional[Path] = None,
    customers: int = 1000,
    products: int = 200,
    orders: int = 5000,
) -> Dict[str, Path]:
    """Generate all synthetic datasets and return their paths."""
    configure_logging()
    base_dir = raw_dir or RAW_DATA_DIR
    base_dir.mkdir(parents=True, exist_ok=True)

    customers_path = generate_customer_data(base_dir / "customers.csv", n=customers)
    products_path = generate_product_data(base_dir / "products.csv", n=products)

    customer_df = pd.read_csv(customers_path)
    product_df = pd.read_csv(products_path)
    orders_path = generate_order_data(
        base_dir / "orders.csv",
        n=orders,
        customer_ids=customer_df["customer_id"].astype(str).tolist(),
        product_ids=product_df["product_id"].astype(str).tolist(),
    )

    return {
        "customers": customers_path,
        "products": products_path,
        "orders": orders_path,
    }


if __name__ == "__main__":
    generate_all_datasets()
