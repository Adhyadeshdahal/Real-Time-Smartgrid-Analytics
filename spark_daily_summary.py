import time
import math
import json
import numpy as np
import torch
import torch.nn as nn
from datetime import datetime
from collections import deque

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import (
    col, from_json, to_timestamp, window, lit, struct, to_json, broadcast,
    sum as _sum, avg as _avg, count as _count
)
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, DoubleType
)

# --------------------------------------------------------
# CONFIG
# --------------------------------------------------------
KAFKA_BOOTSTRAP = "localhost:9092"
INPUT_TOPIC = "smartgrid_prices_summary"
OUTPUT_TOPIC = "smartgrid_prices_cassandra"
RECENT_HOURS = 6
PROCESSING_INTERVAL = "25 minutes"
CUSTOMERS = 20
OUTPUT_TABLE = "customer_daily_summary"
CHECKPOINT_LOCATION = "/tmp/spark_daily_summary_checkpoint"

class Config:
    PEAK_HOURS = [7, 8, 9, 17, 18, 19, 20]
    PRICE_BIN=[0.10, 0.15, 0.20, 0.25, 0.30, 0.35, 0.40, 0.45, 0.50]

config = Config()

# --------------------------------------------------------
# JSON SCHEMA
# --------------------------------------------------------
schema = StructType([
    StructField("timestamp", StringType(), True),
    StructField("year", IntegerType(), True),
    StructField("month", IntegerType(), True),
    StructField("day", IntegerType(), True),
    StructField("hour", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("consumption_kwh", DoubleType(), True),
    StructField("retail_price", DoubleType(), True),
    StructField("total_price", DoubleType(), True),
    StructField("total_consumption_kwh", DoubleType(), True)
])
# --------------------------------------------------------
# SPARK WITH CASSANDRA
# --------------------------------------------------------
spark = SparkSession.builder \
    .appName("SmartGrid-Kafka-RL-Cassandra") \
    .master("local[*]") \
    .config("spark.cassandra.connection.host", "localhost") \
    .config("spark.cassandra.connection.port", "9042") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Read Kafka
raw = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP) \
    .option("subscribe", INPUT_TOPIC) \
    .option("startingOffsets", "latest") \
    .option("failOnDataLoss", "false") \
    .load()

json_df = raw.selectExpr("CAST(value AS STRING) AS json_str")
parsed = json_df.select(from_json(col("json_str"), schema).alias("data")).select("data.*")

parsed = parsed.withColumn("ts", to_timestamp(col("timestamp")))
hourly_agg = parsed.groupBy(
    col("customer_id"),
    col("year"), 
    col("month"), 
    col("day"), 
).agg(
    _sum("consumption_kwh").alias("total_consumption_kwh"), 
    _avg("retail_price").alias("avg_price_per_kwh"), 
    _sum("total_price").alias("total_price"),
    _count("*").alias("hours_count")  
)

# --------------------------------------------------------
# FOREACH BATCH LOGIC
# --------------------------------------------------------
def process_batch(batch_df, batch_id):

    # Safer way to check for empty DataFrame
    try:
        if batch_df.rdd.isEmpty():
            return
    except Exception as e:
        print(f"Error checking batch: {e}")
        return
    
    try:
        rows = batch_df.collect()
        if not rows:
            return
    except Exception as e:
        print(f"Error collecting batch: {e}")
        return

    price_data = []
    
    for row in rows:
        year, month, day = row["year"], row["month"], row["day"]
        total_consumption = float(row["total_consumption_kwh"])
        total_price = float(row["total_price"])
        avg_price_per_kwh = float(row["avg_price_per_kwh"])
        hours_count = int(row["hours_count"])
        customer_id = int(row["customer_id"])
        # Store price decision for this customer and day
        price_data.append({
            "year": int(year),
            "month": int(month),
            "day": int(day),
            "total_price": float(total_price),
            "total_consumption_kwh": float(total_consumption),
            "avg_price_per_kwh": float(avg_price_per_kwh),
            "hours_count": int(hours_count),
            "customer_id": int(customer_id)
        })
        
        print(f"Generated price: year={year}, month={month}, day={day},customer_id={customer_id},hours_count={hours_count}, "
              f"consumption={total_consumption:.2f}, total_price={total_price:.4f}")

    # Step 3: If no new prices were generated, return
    if not price_data:
        print("No new prices generated for this batch")
        return

    # Step 4: Create price DataFrame and broadcast join with customer data
    price_df = spark.createDataFrame(price_data)

    # Step 5: Calculate total_price for each customer
    final_output = price_df.select(
        col("customer_id"),
        col("year"),
        col("month"),
        col("day"),
        col("total_consumption_kwh"),
        col("total_price"),
        col("avg_price_per_kwh"),
        col("hours_count")
    )
    # Step 6: Write detailed records to Cassandra
    final_output.write \
        .format("org.apache.spark.sql.cassandra") \
        .mode("append") \
        .option("keyspace", "smartgrid") \
        .option("table", OUTPUT_TABLE) \
        .save()

    record_count = final_output.count()
    print(f"Sent {record_count} detailed records to Cassandra: smartgrid.{OUTPUT_TABLE}")

# --------------------------------------------------------
# STREAMING START
# --------------------------------------------------------
print("Starting streaming query...")
print(f"Reading from: {INPUT_TOPIC}")
print(f"Writing to: {OUTPUT_TOPIC}")
print(f"Checkpoint location: {CHECKPOINT_LOCATION}")
print("=" * 60)

query = hourly_agg.writeStream \
    .outputMode("update") \
    .foreachBatch(process_batch) \
    .option("checkpointLocation", CHECKPOINT_LOCATION) \
    .trigger(processingTime=PROCESSING_INTERVAL) \
    .start()

print("Started querying... Waiting for data...")

query.awaitTermination()