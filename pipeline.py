import os
import json
import time
import threading
import requests

from transforms import check_quality
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp, avg
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

os.environ["HADOOP_HOME"] = "C:/hadoop"
COINS = ["bitcoin", "ethereum", "solana"]
TOPIC = "crypto-prices"
BASE_PATH = "C:/Users/pyedp/Documents/Pypline_prac/lakehouse"

def fetch_and_produce(producer):
    try:
        resp = requests.get(
            "https://api.coingecko.com/api/v3/simple/price",
            params={"ids": ",".join(COINS), "vs_currencies": "usd"},
            timeout=10
        )
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 60))
            print(f"Rate limited. Waiting {retry_after}s...")
            time.sleep(retry_after)
            return
        resp.raise_for_status()
        data = resp.json()
        for coin, info in data.items():
            msg = {"coin": coin, "price_usd": info["usd"], "ts": time.time()}
            producer.send(TOPIC, msg)
            print(f"Produced: {msg}")
        producer.flush()
    except Exception as e:
        print(f"Producer error: {e}")

spark = SparkSession.builder \
    .appName("CryptoLakehouse") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
            "io.delta:delta-spark_2.12:3.1.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.driver.host", "localhost") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("coin", StringType()),
    StructField("price_usd", DoubleType()),
    StructField("ts", DoubleType())
])

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def producer_loop():
    while True:
        fetch_and_produce(producer)
        time.sleep(30)

threading.Thread(target=producer_loop, daemon=True).start()

raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "localhost:9092") \
    .option("subscribe", TOPIC) \
    .option("startingOffsets", "latest") \
    .load()

batch_count = [0]

def process_batch(batch_df, batch_id):
    batch_df.cache()

    # Bronze — raw, append only
    bronze = batch_df.select(
        col("value").cast("string").alias("raw_value"),
        col("timestamp").alias("kafka_ts"),
        current_timestamp().alias("ingested_at")
    )
    bronze.write.format("delta").mode("append").save(f"{BASE_PATH}/bronze/crypto")

    # Silver — parsed, cleaned
    silver = batch_df.select(
        from_json(col("value").cast("string"), schema).alias("d")
    ).select(
        "d.coin", "d.price_usd", "d.ts",
        current_timestamp().alias("ingested_at")
    )
    silver = check_quality(silver, "silver").cache()
    silver.write.format("delta").mode("append").save(f"{BASE_PATH}/silver/crypto")

    # Gold — running all-time average per coin across all silver history
    silver_all = spark.read.format("delta").load(f"{BASE_PATH}/silver/crypto")
    gold = silver_all.groupBy("coin").agg(avg("price_usd").alias("avg_price_usd"))
    gold.write.format("delta").mode("overwrite").save(f"{BASE_PATH}/gold/crypto")

    batch_count[0] += 1
    print(f"\n--- Batch {batch_count[0]} (id={batch_id}) ---")
    print("Silver:")
    silver.show(truncate=False)
    print("Gold:")
    gold.show(truncate=False)

    # Unpersist silver as it wasnt present previously 
    silver.unpersist()
    # unpersist to free up memory
    batch_df.unpersist()

print("Starting pipeline. Ctrl+C to stop.\n")

query = raw_stream.writeStream \
    .foreachBatch(process_batch) \
    .option("checkpointLocation", f"{BASE_PATH}/checkpoints/crypto") \
    .trigger(processingTime="15 seconds") \
    .start() 

try:
    query.awaitTermination()
except KeyboardInterrupt:
    query.stop()
    producer.flush()
    producer.close()
