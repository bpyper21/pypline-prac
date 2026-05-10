import json
import time
import requests
import os
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, current_timestamp, avg, window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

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
        data = resp.json()
        for coin, info in data.items():
            msg = {"coin": coin, "price_usd": info["usd"], "ts": time.time()}
            producer.send(TOPIC, msg)
            print(f"Produced: {msg}")
        producer.flush()
    except Exception as e:
        print(f"Producer error: {e}")

#basic data quality checks: non-null, price > 0 and < 10M
def check_quality(df, layer):
    total = df.count()
    nulls = df.filter(col("coin").isNull() | col("price_usd").isNull()).count()
    out_of_range = df.filter((col("price_usd") <= 0) | (col("price_usd") > 10_000_000)).count()
    
    print(f"\n[DQ {layer}] total={total} nulls={nulls} out_of_range={out_of_range}")
    
    if nulls > 0:
        print(f"  WARNING: {nulls} null records dropped")
    if out_of_range > 0:
        print(f"  WARNING: {out_of_range} out-of-range records dropped")
    
    return df.filter(
        col("coin").isNotNull() &
        col("price_usd").isNotNull() &
        (col("price_usd") > 0) &
        (col("price_usd") <= 10_000_000)
    )

spark = SparkSession.builder \
    .appName("CryptoLakehouse") \
    .config("spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,"
            "io.delta:delta-spark_2.12:3.1.0") \
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension") \
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog") \
    .config("spark.driver.host", "localhost") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("coin", StringType()),
    StructField("price_usd", DoubleType()),
    StructField("ts", DoubleType())
])

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

print("Starting pipeline. Ctrl+C to stop.\n")
batch = 0
while True:
    fetch_and_produce(producer)

    raw = spark.read \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", TOPIC) \
        .option("startingOffsets", "earliest") \
        .load()

    # Bronze — raw, append only
    bronze = raw.select(
        col("value").cast("string").alias("raw_value"),
        col("timestamp").alias("kafka_ts"),
        current_timestamp().alias("ingested_at")
    )
    bronze.write.format("delta").mode("append").save(f"{BASE_PATH}/bronze/crypto")

    # Silver — parsed, cleaned
    silver = raw.select(
        from_json(col("value").cast("string"), schema).alias("d")
    ).select(
        "d.coin", "d.price_usd", "d.ts",
        current_timestamp().alias("ingested_at")
    )
    silver = check_quality(silver, "silver")

    silver.write.format("delta").mode("append").save(f"{BASE_PATH}/silver/crypto")

    # Gold — average price per coin
    gold = silver.groupBy("coin").agg(avg("price_usd").alias("avg_price_usd"))

    gold.write.format("delta").mode("overwrite").save(f"{BASE_PATH}/gold/crypto")

    batch += 1
    print(f"\n--- Batch {batch} ---")
    print("Silver:")
    silver.show(truncate=False)
    print("Gold:")
    gold.show(truncate=False)

    time.sleep(15)