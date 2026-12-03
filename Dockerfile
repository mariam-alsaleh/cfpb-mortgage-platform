FROM python:3.11-slim-bookworm

# Java runtime for Spark (multi-arch: works on Intel and Apple Silicon)
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps curl \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/default-java \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY . .

CMD ["python", "-m", "ingestion.run_pipeline", "--help"]
