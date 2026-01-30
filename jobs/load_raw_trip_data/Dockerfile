FROM apache/spark:3.5.8-python3

USER root

COPY load_raw_trip_data/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

ENV ICEBERG_VERSION=1.7.1
ENV SPARK_VERSION=3.5
ENV SCALA_VERSION=2.12
RUN curl -L -o /opt/spark/jars/iceberg-spark-runtime.jar \
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-${SPARK_VERSION}_${SCALA_VERSION}/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_VERSION}_${SCALA_VERSION}-${ICEBERG_VERSION}.jar"

RUN curl -L -o /opt/spark/jars/gcs-connector-hadoop3-latest.jar \
    "https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar"

COPY common /app/common/
COPY load_raw_trip_data/*.py /app/

RUN mkdir -p /app/data/landing/trip-data && chmod 777 /app/data/landing/trip-data
RUN mkdir -p /app/data/raw && chmod 777 /app/data/raw

WORKDIR /app

ENV ENVIRONMENT=local
ENV GCP_PROJECT_ID=""

USER spark

ENTRYPOINT ["spark-submit", \
    "--master", "local[2]", \
    "--driver-memory", "6g", \
    "--conf", "spark.memory.fraction=0.6", \
    "--conf", "spark.memory.storageFraction=0.3", \
    "--conf", "spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions", \
    "--conf", "spark.sql.catalog.local=org.apache.iceberg.spark.SparkCatalog", \
    "--conf", "spark.sql.catalog.local.type=hadoop", \
    "--conf", "spark.sql.catalog.local.warehouse=/app/data/raw", \
    "--conf", "spark.sql.parquet.enableVectorizedReader=false", \
    "--conf", "spark.sql.shuffle.partitions=32", \
    "/app/load_raw_trip_data.py"]
