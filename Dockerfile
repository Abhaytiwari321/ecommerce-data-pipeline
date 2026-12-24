# Airflow image with Java (for PySpark) and the pipeline's Python packages
FROM apache/airflow:2.11.2-python3.12

USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir pyspark==3.5.3 pandas pyarrow duckdb==2.0.1 psycopg2-binary
