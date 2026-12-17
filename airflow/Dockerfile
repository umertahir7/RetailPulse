
FROM apache/airflow:3.4.1

USER root

RUN mkdir -p /opt/dbt-venv \
    && chown airflow:0 /opt/dbt-venv

USER airflow

RUN python -m venv /opt/dbt-venv \
    && /opt/dbt-venv/bin/pip install --no-cache-dir \
       dbt-core==1.12.6 \
       dbt-snowflake==1.12.3
