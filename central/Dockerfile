FROM python:3.11-slim

WORKDIR /app

# evitar prompts y limpiar después
ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Dependencias (ajusta requirements.txt)
COPY ./requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Copiar código
COPY ./src /app/src
COPY ./web /app/web
COPY ./logs /app/logs

ENV PYTHONUNBUFFERED=1
ENV LISTEN_PORT=5000
ENV WEB_PORT=8080

EXPOSE 5000 8080

# Arrancar la aplicación central
CMD ["python", "src/main.py"]