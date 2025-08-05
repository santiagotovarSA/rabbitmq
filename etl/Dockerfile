# syntax=docker/dockerfile:1.6
# ---------- Etapa base -------------------------------------------------
FROM python:3.11-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    POETRY_VERSION=1.8.2

# Dependencias de sistema (psycopg2, ssl, etc.)
RUN apt-get update && apt-get install -y --no-install-recommends \
        gcc build-essential libpq-dev \
    && rm -rf /var/lib/apt/lists/*


WORKDIR /app

# ───────── Instala las libs de Python ─────────
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# ---------- Copiamos el código ----------------------------------------
COPY . /app

# ---------- Entrypoint -------------------------------------------------
CMD ["python", "main.py"]
