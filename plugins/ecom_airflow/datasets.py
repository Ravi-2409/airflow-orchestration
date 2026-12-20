"""Datasets shared by producer and consumer DAGs (data-aware scheduling).

A Dataset is just a URI string that Airflow tracks. Airflow never connects to it or
checks that it exists: a task *declares* it updated the dataset via ``outlets=[...]``
and, when that task succeeds, the scheduler records a DatasetEvent and triggers every
DAG whose ``schedule`` lists the dataset. Defining the objects once, in one module,
keeps producer and consumer URIs from drifting apart (a typo would silently break
the link). In Airflow 3 Datasets are renamed Assets (``from airflow.sdk import Asset``).
"""

from airflow.datasets import Dataset

FACT_ORDERS = Dataset("duckdb://warehouse/mart/fact_orders")
DAILY_SALES_REPORT = Dataset("reports://ecom/daily_sales")
