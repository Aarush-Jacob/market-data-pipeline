import logging
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    from_json, col, avg, stddev, count,
    current_timestamp, abs as spark_abs, max as spark_max, min as spark_min
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    DoubleType
)
import sys
sys.path.insert(0, '..')
from config import (
    AWS_ACCESS_KEY, AWS_SECRET_KEY,
    AWS_BUCKET_NAME, AWS_REGION
)

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s %(levelname)s %(message)s',
    handlers=[
        logging.FileHandler('../data/consumer.log'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

schema = StructType([
    StructField("ticker", StringType(), True),
    StructField("open", DoubleType(), True),
    StructField("high", DoubleType(), True),
    StructField("low", DoubleType(), True),
    StructField("close", DoubleType(), True),
    StructField("volume", DoubleType(), True),
    StructField("vwap", DoubleType(), True),
    StructField("timestamp", StringType(), True)
])

def create_spark_session():
    return SparkSession.builder \
        .appName("MarketDataPipeline") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
                "org.apache.hadoop:hadoop-aws:3.3.4,"
                "com.amazonaws:aws-java-sdk-bundle:1.12.262") \
        .config("spark.hadoop.fs.s3a.access.key", AWS_ACCESS_KEY) \
        .config("spark.hadoop.fs.s3a.secret.key", AWS_SECRET_KEY) \
        .config("spark.hadoop.fs.s3a.endpoint", "s3.amazonaws.com") \
        .config("spark.hadoop.fs.s3a.impl",
                "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .getOrCreate()

def process_batch(df, epoch_id):
    try:
        if df.count() == 0:
            return

        logger.info(f"Processing batch {epoch_id} — {df.count()} records")

        parsed = df.select(
            from_json(col("value").cast("string"), schema).alias("data")
        ).select("data.*").filter(
            col("close").isNotNull() & col("volume").isNotNull()
        )

        record_count = parsed.count()
        if record_count == 0:
            return

        # RAW LAYER
        parsed.write \
            .mode("append") \
            .json(f"s3a://{AWS_BUCKET_NAME}/raw/")
        logger.info(f"Batch {epoch_id} — wrote {record_count} records to raw layer")

        # CLEANED LAYER
        cleaned = parsed.filter(
            (col("close") > 0) &
            (col("volume") >= 0) &
            (col("high") >= col("low"))
        ).dropDuplicates(["ticker", "timestamp"])

        cleaned_count = cleaned.count()
        cleaned.write \
            .mode("append") \
            .parquet(f"s3a://{AWS_BUCKET_NAME}/cleaned/")
        logger.info(f"Batch {epoch_id} — wrote {cleaned_count} records to cleaned layer")

        # AGGREGATED LAYER
        aggregated = cleaned.groupBy("ticker").agg(
            avg("close").alias("avg_close"),
            stddev("close").alias("close_stddev"),
            avg("volume").alias("avg_volume"),
            stddev("volume").alias("volume_stddev"),
            spark_max("high").alias("period_high"),
            spark_min("low").alias("period_low"),
            avg("vwap").alias("avg_vwap"),
            count("*").alias("record_count")
        ).withColumn(
            "price_range_pct",
            ((col("period_high") - col("period_low")) / col("period_low") * 100)
        ).withColumn(
            "volume_anomaly",
            (col("volume_stddev") / (col("avg_volume") + 0.0001) > 0.5).cast("integer")
        ).withColumn("processed_at", current_timestamp())

        aggregated.write \
            .mode("append") \
            .parquet(f"s3a://{AWS_BUCKET_NAME}/aggregated/")

        anomaly_count = aggregated.filter(col("volume_anomaly") == 1).count()
        logger.info(
            f"Batch {epoch_id} complete — "
            f"{record_count} raw | "
            f"{cleaned_count} cleaned | "
            f"{anomaly_count} anomalies flagged"
        )

    except Exception as e:
        logger.error(f"Error in batch {epoch_id}: {e}")
        raise e

def run_consumer():
    spark = create_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    logger.info("Starting Spark consumer, reading from Kafka...")

    kafka_df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "market_data") \
        .option("startingOffsets", "latest") \
        .load()

    query = kafka_df.writeStream \
        .foreachBatch(process_batch) \
        .option("checkpointLocation", f"s3a://{AWS_BUCKET_NAME}/checkpoints/") \
        .trigger(processingTime="30 seconds") \
        .start()

    logger.info("Consumer running — processing every 30 seconds")
    query.awaitTermination()

if __name__ == "__main__":
    run_consumer()