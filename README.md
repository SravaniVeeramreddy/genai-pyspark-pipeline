# E-commerce PySpark Data Pipeline

This project generates synthetic e-commerce customer, product, and order data, then analyzes it with PySpark to uncover business insights such as revenue trends, top products, customer segments, and order status distribution.

## Project Structure

```text
.
├── data/
│   ├── raw/
│   └── processed/
├── notebooks/
├── src/
│   ├── __init__.py
│   ├── config.py
│   ├── data_generator.py
│   └── spark_analytics.py
├── tests/
│   └── test_pipeline.py
├── requirements.txt
├── README.md
└── .gitignore
```

## Features

- Generate fake customer, product, and order datasets
- Save generated data as CSV files in data/raw
- Analyze data with PySpark
- Write insight reports to data/processed
- Include tests for generation and analytics flow

## Setup

1. Create and activate a virtual environment:
   ```bash
   python -m venv .venv
   source .venv/bin/activate  # Linux/macOS
   .venv\Scripts\activate  # Windows
   ```

2. Install dependencies:
   ```bash
   pip install -r requirements.txt
   ```

3. Run the generator:
   ```bash
   python -m src.data_generator
   ```

4. Run the analytics pipeline:
   ```bash
   python -m src.spark_analytics
   ```

5. Run tests:
   ```bash
   pytest -q
   ```

## Notes

- The project uses local Spark via PySpark.
- Output files are written under data/processed.
