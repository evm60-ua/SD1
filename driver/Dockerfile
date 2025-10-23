FROM python:3.11-slim

WORKDIR /app

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Dependencias
COPY ./requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Código
COPY ./src /app/src
COPY ./logs /app/logs

ENV PYTHONUNBUFFERED=1
# Variables recomendadas: DRIVER_ID, KAFKA_BROKER
CMD ["python", "src/main.py"]