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
INPUT_TOPIC = "smartgrid_consumption_cassandra"
OUTPUT_TOPIC = "smartgrid_prices_cassandra"
RECENT_HOURS = 6
PROCESSING_INTERVAL = "65 seconds"
CUSTOMERS = 20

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
    StructField("day_of_week", IntegerType(), True),
    StructField("customer_id", IntegerType(), True),
    StructField("consumption_kwh", DoubleType(), True),
    StructField("wholesale_price_per_kwh", DoubleType(), True)
])

# --------------------------------------------------------
# DQN MODEL (NECESSARY FOR torch.load)
# --------------------------------------------------------
class DQN(nn.Module):
    """Deep Q-Network for pricing decisions"""

    def __init__(self, state_dim, action_dim, hidden_dim=128):
        super(DQN, self).__init__()

        self.network = nn.Sequential(
            nn.Linear(state_dim, hidden_dim),
            nn.ReLU(),
            nn.Linear(hidden_dim, hidden_dim),
            nn.ReLU(),
            nn.Linear(hidden_dim, hidden_dim // 2),
            nn.ReLU(),
            nn.Linear(hidden_dim // 2, action_dim)
        )

    def forward(self, state):
        return self.network(state)

# --------------------------------------------------------
# RL MODEL WRAPPER
# --------------------------------------------------------
class RLPolicy:
    def __init__(self, model_path):
        self.device = torch.device("cpu")

        # Load full saved model (torch.save(model))
        self.model = torch.load(model_path, map_location="cpu", weights_only=False)
        self.model.eval()

        self.prev_price = 0.10

    @torch.no_grad()
    def act(self, obs):
        # Convert observation into a batch tensor
        x = torch.tensor(obs, dtype=torch.float32).unsqueeze(0)

        # Forward pass → q_values for all price bins
        q_values = self.model(x)[0]    # shape [num_bins]

        # Pick the best bin (argmax)
        action_bin = torch.argmax(q_values).item()

        return config.PRICE_BIN[action_bin]

agent = RLPolicy("/home/student/Downloads/model.pth")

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

# --------------------------------------------------------
# DRIVER-SIDE ROLLING BUFFER
# --------------------------------------------------------
recent_history = []  # list of energy consumption values
processed_hours = set()  # set of processed (year, month, day, hour) tuples


# --------------------------------------------------------
# FOREACH BATCH LOGIC
# --------------------------------------------------------
def process_batch(batch_df, batch_id):
    global recent_history, agent, processed_hours, CUSTOMERS

    # Safer way to check for empty DataFrame
    try:
        if batch_df.rdd.isEmpty():
            return
    except Exception as e:
        print(f"Error checking batch: {e}")
        return

    # Step 1: Aggregate by hour to get total consumption
    hourly_agg = batch_df.groupBy(
        col("year"), 
        col("month"), 
        col("day"), 
        col("hour")
    ).agg(
        _sum("consumption_kwh").alias("total_consumption_kwh"),
        _count("customer_id").alias("customer_number")
    )
    
    # Step 2: Collect aggregated data and generate prices
    try:
        rows = hourly_agg.collect()
        if not rows:
            return
    except Exception as e:
        print(f"Error collecting batch: {e}")
        return

    price_data = []
    
    for row in rows:
        year, month, day, hour = row["year"], row["month"], row["day"], row["hour"]
        total_consumption = float(row["total_consumption_kwh"])
        customer_count = int(row["customer_number"])
        
        hour_key = (year, month, day, hour)

        # Update rolling history
        recent_history.append(total_consumption)
        if len(recent_history) > RECENT_HOURS:
            recent_history.pop(0)

        recent_avg = float(sum(recent_history) / len(recent_history))

        # Compute sin/cos, peaks, etc
        day_datetime = time.strptime(f"{year}-{month}-{day}", "%Y-%m-%d")
        dt = datetime.fromtimestamp(time.mktime(day_datetime))
        day_of_week = dt.weekday()

        is_peak = float(hour in config.PEAK_HOURS)
        hour_sin = math.sin(2 * math.pi * hour / 24)
        hour_cos = math.cos(2 * math.pi * hour / 24)
        day_sin = math.sin(2 * math.pi * day_of_week / 7)
        day_cos = math.cos(2 * math.pi * day_of_week / 7)
        is_weekend = float(day_of_week >= 5)

        obs = np.array([
            total_consumption,
            recent_avg,
            agent.prev_price,
            hour_sin,
            hour_cos,
            day_sin,
            day_cos,
            is_weekend,
            is_peak
        ], dtype=np.float32)

        # Safely call the agent
        try:
            action_price = agent.act(obs)
        except Exception as e:
            print(f"Error in RL agent: {e}")
            action_price = agent.prev_price
        
        agent.prev_price = action_price

        # Store price decision for this hour
        price_data.append({
            "year": int(year),
            "month": int(month),
            "day": int(day),
            "hour": int(hour),
            "retail_price": float(action_price),
            "total_consumption_kwh": float(total_consumption)
        })
        
        print(f"Generated price: year={year}, month={month}, day={day}, hour={hour}, "
              f"consumption={total_consumption:.2f}, price={action_price:.4f}")

    # Step 3: If no new prices were generated, return
    if not price_data:
        print("No new prices generated for this batch")
        return

    # Step 4: Create price DataFrame and broadcast join with customer data
    price_df = spark.createDataFrame(price_data)

    # Join customer data with prices
    joined_df = batch_df.join(
        broadcast(price_df), 
        on=["year", "month", "day", "hour"],
        how="inner"
    )

    # Step 5: Calculate total_price for each customer
    final_output = joined_df.withColumn(
        "total_price",
        col("consumption_kwh") * col("retail_price")
    ).select(
        col("timestamp"),
        col("year"),
        col("month"),
        col("day"),
        col("hour"),
        col("customer_id"),
        col("consumption_kwh"),
        col("retail_price"),
        col("total_price"),
        col("total_consumption_kwh")
    )

    # Step 6: Write detailed records to Cassandra
    final_output.write \
        .format("org.apache.spark.sql.cassandra") \
        .mode("append") \
        .option("keyspace", "smartgrid") \
        .option("table", "customer_prices") \
        .save()

    record_count = final_output.count()
    print(f"Sent {record_count} detailed records to Cassandra: smartgrid.customer_prices")

    # # Step 7: Calculate and write daily summaries
    # daily_summary = final_output.groupBy(
    #     "customer_id", "year", "month", "day"
    # ).agg(
    #     _sum("consumption_kwh").alias("total_consumption_kwh"),
    #     _sum("total_price").alias("total_price"),
    #     _avg("retail_price").alias("avg_price_per_kwh"),
    #     _count("*").alias("hours_count")
    # )

    # daily_summary.write \
    #     .format("org.apache.spark.sql.cassandra") \
    #     .mode("append") \
    #     .option("keyspace", "smartgrid") \
    #     .option("table", "customer_daily_summary") \
    #     .save()

    # print(f"Sent {daily_summary.count()} daily summary records to Cassandra")

    # # Step 8: Calculate and write monthly summaries
    # monthly_summary = final_output.groupBy(
    #     "customer_id", "year", "month"
    # ).agg(
    #     _sum("consumption_kwh").alias("total_consumption_kwh"),
    #     _sum("total_price").alias("total_price"),
    #     _avg("retail_price").alias("avg_price_per_kwh"),
    #     _count("*").alias("hours_count")
    # )

    # monthly_summary.write \
    #     .format("org.apache.spark.sql.cassandra") \
    #     .mode("append") \
    #     .option("keyspace", "smartgrid") \
    #     .option("table", "customer_monthly_summary") \
    #     .save()

    # print(f"Sent {monthly_summary.count()} monthly summary records to Cassandra")

# --------------------------------------------------------
# STREAMING START
# --------------------------------------------------------
print("Starting streaming query...")
print(f"Reading from: {INPUT_TOPIC}")
print(f"Writing to: {OUTPUT_TOPIC}")
print(f"Checkpoint location: /tmp/kafka_read_append_checkpoint")
print("=" * 60)

query = parsed.writeStream \
    .outputMode("append") \
    .foreachBatch(process_batch) \
    .option("checkpointLocation", "/tmp/kafka_read_append_checkpoint") \
    .trigger(processingTime=PROCESSING_INTERVAL) \
    .start()

print("Started querying... Waiting for data...")

query.awaitTermination()