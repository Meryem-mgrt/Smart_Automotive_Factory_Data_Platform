FROM apache/airflow:2.9.3-python3.11

RUN python -m venv /home/airflow/dbt-venv \
    && /home/airflow/dbt-venv/bin/pip install --no-cache-dir --default-timeout=120 --retries 5 "dbt-core>=1.8,<1.9" "dbt-postgres>=1.8,<1.9" \
    && ln -sf /home/airflow/dbt-venv/bin/dbt /home/airflow/.local/bin/dbt

# --- Phase 5 : bibliothèques IA (scikit-learn = anomalies, xgboost = prédiction de panne, joblib = sauvegarde des modèles)
RUN pip install --no-cache-dir --default-timeout=120 --retries 5 scikit-learn==1.5.2 xgboost==2.1.1 joblib==1.4.2
