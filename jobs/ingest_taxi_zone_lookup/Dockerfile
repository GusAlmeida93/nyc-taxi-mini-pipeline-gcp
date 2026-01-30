FROM apache/spark:3.5.8-python3

USER root

COPY ingest_taxi_zone_lookup/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

RUN curl -L -o /opt/spark/jars/gcs-connector-hadoop3-latest.jar \
    "https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar"

COPY common /app/common/
COPY ingest_taxi_zone_lookup/*.py /app/

RUN mkdir -p /app/data/landing/taxi-zone-lookup && chmod 777 /app/data/landing/taxi-zone-lookup

WORKDIR /app

ENV ENVIRONMENT=local
ENV GCP_PROJECT_ID=""

USER spark

ENTRYPOINT ["spark-submit", "--master", "local[*]", "/app/ingest_taxi_zone_lookup.py"]
