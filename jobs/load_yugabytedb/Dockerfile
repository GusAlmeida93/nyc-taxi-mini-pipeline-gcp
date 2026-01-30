FROM apache/spark:3.5.8-python3

USER root

COPY load_yugabytedb/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

ENV ICEBERG_VERSION=1.7.1
ENV SPARK_VERSION=3.5
ENV SCALA_VERSION=2.12
RUN curl -L -o /opt/spark/jars/iceberg-spark-runtime.jar \
    "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-${SPARK_VERSION}_${SCALA_VERSION}/${ICEBERG_VERSION}/iceberg-spark-runtime-${SPARK_VERSION}_${SCALA_VERSION}-${ICEBERG_VERSION}.jar"

ENV POSTGRES_JDBC_VERSION=42.7.3
RUN curl -L -o /opt/spark/jars/postgresql-${POSTGRES_JDBC_VERSION}.jar \
    "https://repo1.maven.org/maven2/org/postgresql/postgresql/${POSTGRES_JDBC_VERSION}/postgresql-${POSTGRES_JDBC_VERSION}.jar"

RUN curl -L -o /opt/spark/jars/gcs-connector-hadoop3-latest.jar \
    "https://storage.googleapis.com/hadoop-lib/gcs/gcs-connector-hadoop3-latest.jar"

ENV SPARK_BQ_VERSION=0.36.1
RUN curl -L -o /opt/spark/jars/spark-bigquery-with-dependencies.jar \
    "https://repo1.maven.org/maven2/com/google/cloud/spark/spark-bigquery-with-dependencies_${SCALA_VERSION}/${SPARK_BQ_VERSION}/spark-bigquery-with-dependencies_${SCALA_VERSION}-${SPARK_BQ_VERSION}.jar"

COPY common /app/common/
COPY load_yugabytedb/*.py /app/

RUN mkdir -p /app/data/dimensional && chmod 777 /app/data/dimensional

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
    "--conf", "spark.sql.catalog.dimensional=org.apache.iceberg.spark.SparkCatalog", \
    "--conf", "spark.sql.catalog.dimensional.type=hadoop", \
    "--conf", "spark.sql.catalog.dimensional.warehouse=/app/data/dimensional", \
    "--conf", "spark.sql.parquet.enableVectorizedReader=false", \
    "--conf", "spark.sql.iceberg.vectorization.enabled=false", \
    "--conf", "spark.sql.shuffle.partitions=64", \
    "/app/load_yugabytedb.py"]
