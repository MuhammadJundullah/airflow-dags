import os

from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    current_timestamp
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)


# ==================================================
# 1. CONFIGURATION
# ==================================================

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "altaria.proxy.rlwy.net:12077"
)

KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "app-logs")

ICEBERG_TABLE = "lake.bronze.app_logs"

CHECKPOINT_PATH = os.getenv(
    "ICEBERG_CHECKPOINT_PATH",
    "/home/user/checkpoints/iceberg-app-logs"
)

TRIGGER_INTERVAL = os.getenv(
    "TRIGGER_INTERVAL",
    "60 seconds"
)


# ==================================================
# 2. SPARK SESSION
# ==================================================

print("[INIT] Starting Apache Spark...")


spark = (
    SparkSession.builder
    .appName("Spark-ETL-DataLake")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("[OK] Spark Session initialized")

# ==================================================
# 3. INITIALIZE ICEBERG CATALOG
# ==================================================

print("[INIT] Connecting to Iceberg REST Catalog...")


spark.sql("""
    CREATE NAMESPACE IF NOT EXISTS lake.bronze
""")

print("[OK] Iceberg namespace ready")


# ==================================================
# 4. CREATE ICEBERG TABLE
# ==================================================

spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {ICEBERG_TABLE} (
        event_timestamp TIMESTAMP,
        service STRING,
        environment STRING,
        level STRING,
        message STRING,
        trace_id STRING,

        method STRING,
        path STRING,
        query STRING,
        user_agent STRING,

        kafka_key STRING,
        kafka_topic STRING,
        kafka_partition INT,
        kafka_offset BIGINT,
        kafka_timestamp TIMESTAMP,

        raw_payload STRING,
        ingested_at TIMESTAMP
    )
    USING iceberg
    PARTITIONED BY (days(kafka_timestamp))
    TBLPROPERTIES (
        'format-version' = '2',
        'write.format.default' = 'parquet',
        'write.parquet.compression-codec' = 'zstd'
    )
""")

print(f"[OK] Iceberg table ready: {ICEBERG_TABLE}")

spark.sql("SHOW TABLES IN lake.bronze").show(
    truncate=False
)


# ==================================================
# 5. DEFINE JSON SCHEMA
# ==================================================

metadata_schema = StructType([
    StructField("method", StringType(), True),
    StructField("path", StringType(), True),
    StructField("query", StringType(), True),
    StructField("user_agent", StringType(), True)
])

log_schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("service", StringType(), True),
    StructField("environment", StringType(), True),
    StructField("level", StringType(), True),
    StructField("message", StringType(), True),
    StructField("trace_id", StringType(), True),
    StructField("metadata", metadata_schema, True)
])


# ==================================================
# 6. KAFKA STRUCTURED STREAMING
# ==================================================

print("[INIT] Connecting to Kafka...")

kafka_df = (
    spark.readStream
    .format("kafka")
    .option(
        "kafka.bootstrap.servers",
        KAFKA_BOOTSTRAP_SERVERS
    )
    .option("subscribe", KAFKA_TOPIC)
    .option("startingOffsets", "earliest")
    .option("failOnDataLoss", "true")
    .option("maxOffsetsPerTrigger", "10000")
    .load()
)

print(f"[OK] Subscribed to Kafka: {KAFKA_TOPIC}")


# ==================================================
# 7. EXTRACT KAFKA PAYLOAD
# ==================================================

raw_df = kafka_df.select(
    col("key").cast("string").alias("kafka_key"),
    col("value").cast("string").alias("raw_payload"),
    col("topic").alias("kafka_topic"),
    col("partition").alias("kafka_partition"),
    col("offset").alias("kafka_offset"),
    col("timestamp").alias("kafka_timestamp")
)


# ==================================================
# 8. PARSE JSON
# ==================================================

parsed_df = raw_df.withColumn(
    "data",
    from_json(
        col("raw_payload"),
        log_schema
    )
)


# ==================================================
# 9. TRANSFORM AND FLATTEN
# ==================================================

flattened_df = parsed_df.select(

    # Application log
    to_timestamp(
        col("data.timestamp")
    ).alias("event_timestamp"),

    col("data.service").alias("service"),
    col("data.environment").alias("environment"),
    col("data.level").alias("level"),
    col("data.message").alias("message"),
    col("data.trace_id").alias("trace_id"),

    # HTTP metadata
    col("data.metadata.method").alias("method"),
    col("data.metadata.path").alias("path"),
    col("data.metadata.query").alias("query"),
    col("data.metadata.user_agent").alias("user_agent"),

    # Kafka metadata
    col("kafka_key"),
    col("kafka_topic"),
    col("kafka_partition"),
    col("kafka_offset"),
    col("kafka_timestamp"),

    # Raw data and ingestion metadata
    col("raw_payload"),
    current_timestamp().alias("ingested_at")
)

print("[OK] Data transformation configured")

flattened_df.printSchema()


# ==================================================
# 10. ICEBERG STRUCTURED STREAMING SINK
# ==================================================

print("[INIT] Starting Iceberg Streaming Sink...")

query = (
    flattened_df.writeStream
    .format("iceberg")
    .outputMode("append")
    .queryName("Kafka-to-Iceberg")
    .option(
        "checkpointLocation",
        CHECKPOINT_PATH
    )
    .option("fanout-enabled", "true")
    .trigger(
        processingTime=TRIGGER_INTERVAL
    )
    .toTable(ICEBERG_TABLE)
)


# ==================================================
# 11. PIPELINE STATUS
# ==================================================

print("=" * 60)
print("       SPARK DATA LAKE PIPELINE RUNNING")
print("=" * 60)
print(f"Kafka Topic   : {KAFKA_TOPIC}")
print(f"Iceberg Table : {ICEBERG_TABLE}")
print(f"Checkpoint    : {CHECKPOINT_PATH}")
print(f"Trigger       : {TRIGGER_INTERVAL}")
print("Spark UI      : Port 4040")
print("=" * 60)


# ==================================================
# 12. KEEP STREAMING ALIVE
# ==================================================

try:
    while not query.awaitTermination(5):
        Path("/tmp/stream-active").touch()
    raise RuntimeError("Streaming query terminated unexpectedly")

except KeyboardInterrupt:
    print("[STOP] Stopping streaming query...")

except Exception as error:
    print(f"[ERROR] Streaming failed: {error}")
    raise

finally:
    if query.isActive:
        query.stop()

    spark.stop()

    print("[STOP] Spark Session stopped")
