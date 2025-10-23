FROM python:3.11-slim

WORKDIR /app

# Dependencias (ajusta requirements.txt si existe)
COPY ./requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# Copiar código
COPY ./src /app/src
COPY ./web /app/web
COPY ./logs /app/logs

ENV PYTHONUNBUFFERED=1

# Por defecto arrancar una única instancia (usa HOSTNAME/CP_ID como fallback)
CMD ["python", "src/main.py"]