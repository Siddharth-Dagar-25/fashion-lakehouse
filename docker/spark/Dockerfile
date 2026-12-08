FROM eclipse-temurin:17-jre-jammy

ENV SPARK_VERSION=3.5.3 \
    HADOOP_VERSION=3 \
    SPARK_HOME=/opt/spark \
    PYTHONUNBUFFERED=1 \
    PYSPARK_PYTHON=python3 \
    DELTA_ROOT=/opt/lakehouse/data/delta \
    CHECKPOINT_ROOT=/opt/lakehouse/data/checkpoints \
    SEED_ROOT=/opt/lakehouse/data/seed \
    SPARK_WAREHOUSE=/opt/lakehouse/spark-warehouse

RUN apt-get update && apt-get install -y --no-install-recommends \
      python3 python3-pip curl ca-certificates \
    && rm -rf /var/lib/apt/lists/*

# Official Spark binary
RUN curl -fsSL "https://archive.apache.org/dist/spark/spark-${SPARK_VERSION}/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}.tgz" \
    | tar -xz -C /opt \
 && mv "/opt/spark-${SPARK_VERSION}-bin-hadoop${HADOOP_VERSION}" "${SPARK_HOME}"

ENV PATH="${SPARK_HOME}/bin:${PATH}"

# Pre-download Delta + Kafka packages into Ivy cache on image build
RUN pip3 install --no-cache-dir pyspark==3.5.3 delta-spark==3.2.1 kafka-python-ng==2.2.3 faker==33.1.0 \
 && python3 - <<'PY'
from pyspark.sql import SparkSession
spark = (
    SparkSession.builder.master("local[1]")
    .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)
spark.range(1).count()
spark.stop()
print("Spark packages cached")
PY

WORKDIR /opt/lakehouse
COPY . /opt/lakehouse

CMD ["python3", "-m", "jobs.bronze_stream", "--duration", "120"]
