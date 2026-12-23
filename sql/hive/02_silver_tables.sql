-- Optional (profile "hive"): SQL over the silver and quarantine Parquet files.
-- Run: docker exec -i hive beeline -u jdbc:hive2://localhost:10000/ -f /dev/stdin < sql/hive/02_silver_tables.sql
CREATE DATABASE IF NOT EXISTS rees46_silver;

CREATE EXTERNAL TABLE IF NOT EXISTS rees46_silver.events (
    event_ts      TIMESTAMP,
    event_type    STRING,
    product_id    BIGINT,
    category_id   BIGINT,
    category_code STRING,
    category_l1   STRING,
    category_l2   STRING,
    category_l3   STRING,
    brand         STRING,
    price         DOUBLE,
    user_id       BIGINT,
    user_session  STRING,
    `_extra`      STRING
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/rees46/silver/events';

CREATE EXTERNAL TABLE IF NOT EXISTS rees46_silver.events_rejected (
    reject_reason  STRING,
    event_time     STRING,
    event_type     STRING,
    product_id     STRING,
    user_id        STRING,
    price          STRING,
    user_session   STRING,
    `_extra`       STRING,
    quarantined_at TIMESTAMP
)
PARTITIONED BY (event_date STRING)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/rees46/quarantine/events';

MSCK REPAIR TABLE rees46_silver.events;
MSCK REPAIR TABLE rees46_silver.events_rejected;

-- Funnel per day straight from silver
SELECT event_date,
       SUM(CASE WHEN event_type = 'view' THEN 1 ELSE 0 END)     AS views,
       SUM(CASE WHEN event_type = 'cart' THEN 1 ELSE 0 END)     AS carts,
       SUM(CASE WHEN event_type = 'purchase' THEN 1 ELSE 0 END) AS purchases
FROM rees46_silver.events
GROUP BY event_date
ORDER BY event_date;

SELECT event_date, reject_reason, COUNT(*) AS rows_rejected
FROM rees46_silver.events_rejected
GROUP BY event_date, reject_reason
ORDER BY event_date, reject_reason;
