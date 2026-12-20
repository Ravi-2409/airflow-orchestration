"""Assets shared by producer and consumer DAGs (data-aware scheduling).

An Asset (called a Dataset in Airflow 2) is a name/URI that Airflow tracks. Airflow
never connects to it or checks that it exists: a task *declares* it updated the asset
via ``outlets=[...]`` and, when that task succeeds, the scheduler records an AssetEvent
and triggers every DAG whose ``schedule`` lists the asset. Defining the objects once,
in one module, keeps producer and consumer URIs from drifting apart (a typo would
silently break the link).
"""

from airflow.sdk import Asset

FACT_ORDERS = Asset(name="fact_orders", uri="duckdb://warehouse/mart/fact_orders")
DAILY_SALES_REPORT = Asset(name="daily_sales_report", uri="reports://ecom/daily_sales")
