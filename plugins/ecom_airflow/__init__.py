"""Airflow-specific glue: custom hook, custom operator, shared defaults and Datasets.

This directory is mounted at ``/opt/airflow/plugins``, which Airflow puts on
``sys.path``. Code here *may* import Airflow; the business logic it calls lives in
``src/ecom_pipeline`` and must not.
"""
