-- Optional (profile "hive"): SQL over the streaming output on HDFS (one folder per micro-batch).
-- Run: docker exec -i hive beeline -u jdbc:hive2://localhost:10000/ -f /dev/stdin < sql/hive/03_stream_tables.sql
CREATE DATABASE IF NOT EXISTS rees46_stream;

CREATE EXTERNAL TABLE IF NOT EXISTS rees46_stream.events (
    event_id            STRING,
    event_ts            TIMESTAMP,
    event_type          STRING,
    product_id          BIGINT,
    category_id         BIGINT,
    category_code       STRING,
    category_l1         STRING,
    category_l2         STRING,
    category_l3         STRING,
    brand               STRING,
    price               DOUBLE,
    user_id             BIGINT,
    user_session        STRING,
    `_extra`            STRING,
    original_event_time STRING,
    kafka_ts            TIMESTAMP
)
PARTITIONED BY (batch_id BIGINT)
STORED AS PARQUET
LOCATION 'hdfs://namenode:8020/data/rees46/stream/events';

MSCK REPAIR TABLE rees46_stream.events;

SELECT batch_id, COUNT(*) AS events, MIN(event_ts) AS first_event, MAX(event_ts) AS last_event
FROM rees46_stream.events
GROUP BY batch_id
ORDER BY batch_id;
