FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir --default-timeout=120 --retries 5 "dbt-core>=1.8,<1.9" "dbt-postgres>=1.8,<1.9"

COPY . .

ENV PYTHONUNBUFFERED=1
