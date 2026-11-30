FROM python:3.11-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY sf_simulator ./sf_simulator

ENV PYTHONUNBUFFERED=1

CMD ["python", "-m", "sf_simulator.main"]
