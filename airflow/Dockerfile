FROM apache/airflow:2.9.3-python3.11

RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir --default-timeout=120 --retries 5 "dbt-core>=1.8,<1.9" "dbt-postgres>=1.8,<1.9" \
    && ln -sf /home/airflow/dbt-venv/bin/dbt /home/airflow/.local/bin/dbt
