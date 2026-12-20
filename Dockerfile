# Extend the official image instead of using _PIP_ADDITIONAL_REQUIREMENTS: dependencies
# are installed once at build time, not on every container start.
FROM apache/airflow:2.10.5-python3.11

COPY requirements.txt /tmp/requirements.txt
# Install as the airflow user (the official image forbids pip as root). The constraint
# file keeps our extra packages from upgrading anything Airflow depends on.
RUN pip install --no-cache-dir -r /tmp/requirements.txt \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.11.txt"
