FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir dbt-postgres>=1.8,<2.0

COPY . .

ENV PYTHONUNBUFFERED=1
