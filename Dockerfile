# Image Python avec Java 17 pour Spark.
FROM python:3.11-slim-bookworm
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/*

# Installe les bibliothèques avant de copier le code (cache Docker).
WORKDIR /app
COPY requirements*.txt ./
RUN pip install --no-cache-dir -r requirements-docker.txt

# Copie les scripts et configure une mémoire Spark raisonnable.
COPY *.py ./
COPY sql ./sql
COPY notebooks ./notebooks
ENV PYTHONUNBUFFERED=1 SPARK_LOCAL_IP=127.0.0.1 OMP_NUM_THREADS=4
