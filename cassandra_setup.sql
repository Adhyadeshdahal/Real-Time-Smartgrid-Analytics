-- ============================================================
-- CASSANDRA SETUP FOR SMARTGRID PROJECT
-- OPTIMIZED FOR CUSTOMER-CENTRIC QUERIES
-- ============================================================

-- Step 1: Connect to Cassandra
-- Run: cqlsh localhost

-- Step 2: Create Keyspace (if not exists)
CREATE KEYSPACE IF NOT EXISTS smartgrid 
WITH replication = {
    'class': 'SimpleStrategy', 
    'replication_factor': 1
};

-- Step 3: Use the keyspace
USE smartgrid;

-- Step 4: Create the customer_prices table (CUSTOMER-CENTRIC DESIGN)
-- This design is optimized for querying by customer_id first
CREATE TABLE IF NOT EXISTS customer_prices (
    customer_id INT,
    year INT,
    month INT,
    day INT,
    hour INT,
    timestamp TEXT,
    consumption_kwh DOUBLE,
    retail_price DOUBLE,
    total_price DOUBLE,
    total_consumption_kwh DOUBLE,
    PRIMARY KEY ((customer_id, year, month), day, hour)
) WITH CLUSTERING ORDER BY (day ASC, hour ASC);

-- Alternative: If you want to query across years easily
-- CREATE TABLE IF NOT EXISTS customer_prices (
--     customer_id INT,
--     year INT,
--     month INT,
--     day INT,
--     hour INT,
--     timestamp TEXT,
--     consumption_kwh DOUBLE,
--     retail_price DOUBLE,
--     total_price DOUBLE,
--     total_consumption_kwh DOUBLE,
--     PRIMARY KEY (customer_id, year, month, day, hour)
-- ) WITH CLUSTERING ORDER BY (year DESC, month DESC, day DESC, hour DESC);

-- Step 5: Verify table creation
DESCRIBE TABLE customer_prices;

-- ============================================================
-- YOUR REQUIRED QUERIES
-- ============================================================

-- Query 1: Monthly total for a customer
SELECT customer_id, year, month, SUM(total_price) AS MONTHLY_TOTAL 
FROM customer_prices 
WHERE customer_id = 5 AND year = 2024 AND month = 1
GROUP BY customer_id, year, month;

-- Query 2: Daily total for a customer in a month
INSERT INTO customer_daily_summary(customer_id, year, month, day, total_price)
    SELECT customer_id, year, month, day, SUM(total_price) AS DAILY_TOTAL 
    FROM customer_prices 
    WHERE (year,month,day)=(select max(year),max(month),max(day) FROM customer_prices)
    GROUP BY customer_id, year, month, day;

-- Query 3: Hourly details for a customer in a month
SELECT customer_id, year, month, day, hour, total_price, consumption_kwh, retail_price
FROM customer_prices 
WHERE customer_id = 5 AND year = 2024 AND month = 1;

-- Query 4: Get specific day for a customer
SELECT customer_id, year, month, day, hour, total_price, consumption_kwh
FROM customer_prices 
WHERE customer_id = 5 AND year = 2024 AND month = 1 AND day = 15;

-- Query 5: Get specific hour for a customer
SELECT * FROM customer_prices 
WHERE customer_id = 5 AND year = 2024 AND month = 1 AND day = 15 AND hour = 10;

-- ============================================================
-- ADDITIONAL USEFUL QUERIES
-- ============================================================

-- Get all data for a customer in a year
SELECT * FROM customer_prices 
WHERE customer_id = 5 AND year = 2024 AND month IN (1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12);

-- Get customer's consumption for a specific time range
SELECT customer_id, year, month, day, hour, consumption_kwh, total_price
FROM customer_prices 
WHERE customer_id = 5 AND year = 2024 AND month = 1 AND day >= 10 AND day <= 20;

-- Calculate average daily consumption for a customer
SELECT customer_id, year, month, day, AVG(consumption_kwh) as avg_hourly_consumption
FROM customer_prices 
WHERE customer_id = 5 AND year = 2024 AND month = 1
GROUP BY customer_id, year, month, day;

-- ============================================================
-- OPTIONAL: TIME-BASED TABLE (For querying by time first)
-- ============================================================

-- If you also need to query by time period (get all customers for an hour)
CREATE TABLE IF NOT EXISTS hourly_prices (
    year INT,
    month INT,
    day INT,
    hour INT,
    customer_id INT,
    timestamp TEXT,
    consumption_kwh DOUBLE,
    retail_price DOUBLE,
    total_price DOUBLE,
    total_consumption_kwh DOUBLE,
    PRIMARY KEY ((year, month, day, hour), customer_id)
) WITH CLUSTERING ORDER BY (customer_id ASC);

-- Query all customers for a specific hour
-- SELECT * FROM hourly_prices 
-- WHERE year = 2024 AND month = 1 AND day = 15 AND hour = 10;

-- ============================================================
-- AGGREGATION TABLES (Pre-computed for performance)
-- ============================================================

-- Monthly summary table (pre-aggregated)
CREATE TABLE IF NOT EXISTS customer_monthly_summary (
    customer_id INT,
    year INT,
    month INT,
    total_consumption_kwh DOUBLE,
    total_price DOUBLE,
    avg_price_per_kwh DOUBLE,
    hours_count INT,
    PRIMARY KEY (customer_id, year, month)
) WITH CLUSTERING ORDER BY (year DESC, month DESC);

-- Daily summary table (pre-aggregated)
CREATE TABLE IF NOT EXISTS customer_daily_summary (
    customer_id INT,
    year INT,
    month INT,
    day INT,
    total_consumption_kwh DOUBLE,
    total_price DOUBLE,
    avg_price_per_kwh DOUBLE,
    hours_count INT,
    PRIMARY KEY ((customer_id, year, month), day)
) WITH CLUSTERING ORDER BY (day DESC);

-- Fast queries on pre-aggregated data:
-- SELECT * FROM customer_monthly_summary WHERE customer_id = 5 AND year = 2024;
-- SELECT * FROM customer_daily_summary WHERE customer_id = 5 AND year = 2024 AND month = 1;

-- ============================================================
-- MAINTENANCE COMMANDS
-- ============================================================

-- Drop table (if needed to recreate)
-- DROP TABLE customer_prices;

-- Truncate table (delete all data)
-- TRUNCATE customer_prices;

-- Count total records
SELECT COUNT(*) FROM customer_prices;

-- Count records for a customer
SELECT COUNT(*) FROM customer_prices WHERE customer_id = 5 AND year = 2024 AND month = 1;

-- ============================================================
-- INDEXES (Use sparingly - they impact write performance)
-- ============================================================

-- If you need to search by timestamp (not recommended as primary access pattern)
-- CREATE INDEX ON customer_prices (timestamp);

-- ============================================================
-- NOTES ON TABLE DESIGN
-- ============================================================

/*
PRIMARY KEY ((customer_id, year, month), day, hour)

Breakdown:
- Partition Key: (customer_id, year, month) 
  → All data for a customer in a specific month is stored together
  → Enables efficient queries like "get all January 2024 data for customer 5"

- Clustering Keys: day, hour
  → Data is sorted by day, then hour within each partition
  → Enables range queries like "get days 10-20" or "get hours 9-17"

This design is optimized for:
✓ Query by customer_id + year + month (FAST - partition key)
✓ Filter by day range (FAST - clustering key)
✓ Filter by hour range (FAST - clustering key)
✓ Aggregate monthly totals (FAST - single partition read)
✓ Aggregate daily totals (FAST - single partition read)

Not optimized for:
✗ Query all customers for a time period (use hourly_prices table)
✗ Query across multiple months without specifying all months
*/