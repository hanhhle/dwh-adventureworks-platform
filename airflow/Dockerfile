# syntax=docker/dockerfile:1.7
#
# Airflow 3 + astronomer-cosmos + dlt, with dbt Core in its own virtualenv (/opt/dbt-venv)
# to avoid dependency conflicts between Airflow and dbt.
FROM apache/airflow:3.4.1-python3.12

USER root
RUN apt-get update \
 && apt-get install -y --no-install-recommends postgresql-client git \
 && rm -rf /var/lib/apt/lists/* \
 && python -m venv /opt/dbt-venv \
 && chown -R airflow:0 /opt/dbt-venv \
 && mkdir -p /opt/airflow/dbt_docs /opt/airflow/git \
 && chown -R airflow:0 /opt/airflow/dbt_docs /opt/airflow/git \
 && chmod 775 /opt/airflow/dbt_docs /opt/airflow/git

USER airflow
COPY dbt/requirements.txt /tmp/requirements-dbt.txt
RUN /opt/dbt-venv/bin/pip install --no-cache-dir -r /tmp/requirements-dbt.txt

COPY airflow/requirements.txt /tmp/requirements-airflow.txt
# Pinning apache-airflow keeps pip from changing the base Airflow version.
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements-airflow.txt

ENV DBT_EXECUTABLE=/opt/dbt-venv/bin/dbt
