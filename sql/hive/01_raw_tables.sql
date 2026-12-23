-- Optional (profile "hive"): SQL over the raw layer, straight on the HDFS files.
-- Run: docker exec -i hive beeline -u jdbc:hive2://localhost:10000/ -f /dev/stdin < sql/hive/01_raw_tables.sql
CREATE DATABASE IF NOT EXISTS rees46_raw;

CREATE EXTERNAL TABLE IF NOT EXISTS rees46_raw.events (
    event_time    STRING,
    event_type    STRING,
    product_id    BIGINT,
    category_id   BIGINT,
    category_code STRING,
    brand         STRING,
    price         DOUBLE,
    user_id       BIGINT,
    user_session  STRING
)
PARTITIONED BY (event_date STRING)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:8020/data/rees46/raw/events'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- New days arrive as new folders: register them
MSCK REPAIR TABLE rees46_raw.events;

SELECT event_date, COUNT(*) AS events
FROM rees46_raw.events
GROUP BY event_date
ORDER BY event_date;
