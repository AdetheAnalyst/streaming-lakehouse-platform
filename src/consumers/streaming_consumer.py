"""
PySpark Structured Streaming Consumer
Kafka → Delta Lake with exactly-once semantics and schema evolution.
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, LongType, DoubleType
from delta.tables import DeltaTable
import os

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC", "orders")
DELTA_PATH      = os.getenv("DELTA_BRONZE_PATH", "s3a://datalake/bronze/orders")
CHECKPOINT_PATH = os.getenv("CHECKPOINT_PATH", "s3a://datalake/checkpoints/orders")

ORDER_SCHEMA = StructType([
    StructField("order_id",    StringType(), False),
    StructField("customer_id", StringType(), False),
    StructField("amount",      DoubleType(), False),
    StructField("currency",    StringType(), True),
    StructField("status",      StringType(), False),
    StructField("event_time",  LongType(),   False),
])

def build_spark() -> SparkSession:
    return (SparkSession.builder
        .appName("streaming-lakehouse")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.streaming.schemaInference", "true")
        .getOrCreate())

def upsert_to_delta(batch_df, batch_id):
    """Merge micro-batch into Delta Lake — handles duplicates and late arrivals."""
    if batch_df.isEmpty():
        return
    if DeltaTable.isDeltaTable(spark, DELTA_PATH):
        delta_table = DeltaTable.forPath(spark, DELTA_PATH)
        (delta_table.alias("target")
            .merge(batch_df.alias("source"), "target.order_id = source.order_id")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute())
    else:
        batch_df.write.format("delta").mode("overwrite").save(DELTA_PATH)

if __name__ == "__main__":
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    raw = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", 10000)
        .option("kafka.isolation.level", "read_committed")
        .load())

    parsed = (raw
        .select(from_json(col("value").cast("string"), ORDER_SCHEMA).alias("data"))
        .select("data.*")
        .withColumn("ingested_at", current_timestamp()))

    query = (parsed.writeStream
        .format("delta")
        .outputMode("update")
        .option("checkpointLocation", CHECKPOINT_PATH)
        .option("mergeSchema", "true")
        .foreachBatch(upsert_to_delta)
        .trigger(processingTime="30 seconds")
        .start())

    query.awaitTermination()
