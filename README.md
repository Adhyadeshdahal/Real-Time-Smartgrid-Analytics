# Smart Grid Big Data Streaming & Analytics Platform

This repository contains the code for a real-time smart grid analytics and dynamic pricing platform. The project ingests synthetic smart meter data at scale, computes real-time aggregations, and integrates a Deep Q-Network (DQN) agent to predict and optimize retail electricity prices based on grid load.

![Smart Grid Architecture](assets/BDC%20Architecture.png)

## Core Technologies
- **Apache Kafka:** High-throughput ingestion of synthetic smart meter data.
- **Apache Spark (Structured Streaming):** Real-time aggregation of energy consumption (hourly, daily, monthly summaries).
- **Apache Cassandra:** Highly scalable, time-series optimized storage for raw and aggregated meter data.
- **PyTorch (Reinforcement Learning):** DQN-based agent for dynamic pricing optimization.
- **React / Node.js:** (Dashboard/Frontend - *Not included in this repo*)

## Academic Inspiration
The Reinforcement Learning component of this architecture was inspired by the research paper:
> **Dynamic Pricing for Smart Grid with Reinforcement Learning**  
> Byung-Gook Kim, Yu Zhang, Mihaela van der Schaar, and Jang-Won Lee  
> *Samsung Electronics, UCLA, and Yonsei University*  
> [Read the paper here](http://medianetlab.ee.ucla.edu/papers/sg_mdp.pdf)

## Repository Structure
- `stream_generate.py`: Generates synthetic smart meter data and publishes it to Kafka topics.
- `train_dqn.py`: The PyTorch implementation of the Deep Q-Network agent trained to optimize pricing.
- `spark_to_cassandra.py`: The core Spark Streaming pipeline that consumes from Kafka, runs the RL inference on the driver node to determine pricing, and sinks the raw joined data to Cassandra.
- `spark_daily_summary.py`: A Spark pipeline for computing time-based aggregations (e.g., daily summaries).
- `cassandra_setup.sql`: The CQL schema definitions optimized for time-series bucketing and low-latency reads.
- `models/`: Contains the trained `.pth` PyTorch models.
- `assets/`: Architecture diagrams and other visual assets.

## How it Works
1. **Data Ingestion:** `stream_generate.py` simulates thousands of smart meters and pushes the readings into a Kafka topic.
2. **Stream Processing & Pricing:** Spark consumes the data in micro-batches. It aggregates the overall grid consumption and passes this state to the PyTorch DQN model running on the Spark Driver. The model predicts an optimal retail price.
3. **Data Enrichment:** Spark broadcasts the predicted price to all worker nodes, joining it with the individual meter readings to calculate customer bills in a distributed fashion.
4. **Storage:** The enriched raw data and the time-windowed aggregations are sunk into Cassandra tables.
