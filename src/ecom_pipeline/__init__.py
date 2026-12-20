"""Business logic for the e-commerce daily pipeline.

Everything in this package is plain Python (pandas + DuckDB). Nothing here imports
Airflow, which is the single most important design choice of the repo:

* the logic can be unit-tested in milliseconds without an Airflow install;
* the DAG files in ``dags/`` stay thin: they only describe *when* and *in what
  order* things run, and call into this package for *what* runs;
* you could swap Airflow for Dagster, Prefect or Argo without rewriting the logic.
"""

__version__ = "1.0.0"
