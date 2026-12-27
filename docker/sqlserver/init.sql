-- Runs once on every start (idempotent). Creates the warehouse database,
-- the layer schemas and a login for the pipeline (not sa).
-- Variables come from sqlcmd -v: DW_DATABASE, DW_USER, DW_PASSWORD

IF DB_ID(N'$(DW_DATABASE)') IS NULL
    EXEC(N'CREATE DATABASE [$(DW_DATABASE)]');
GO

USE [$(DW_DATABASE)];
GO

IF SCHEMA_ID(N'staging') IS NULL EXEC(N'CREATE SCHEMA staging');      -- loaded by Spark
IF SCHEMA_ID(N'gold') IS NULL EXEC(N'CREATE SCHEMA gold');            -- built by dbt (star schema)
IF SCHEMA_ID(N'quarantine') IS NULL EXEC(N'CREATE SCHEMA quarantine');-- rejected rows
IF SCHEMA_ID(N'ops') IS NULL EXEC(N'CREATE SCHEMA ops');              -- pipeline metrics and watermarks
GO

IF SUSER_ID(N'$(DW_USER)') IS NULL
    EXEC(N'CREATE LOGIN [$(DW_USER)] WITH PASSWORD = N''$(DW_PASSWORD)'', CHECK_POLICY = OFF');
GO

IF USER_ID(N'$(DW_USER)') IS NULL
BEGIN
    EXEC(N'CREATE USER [$(DW_USER)] FOR LOGIN [$(DW_USER)]');
    EXEC(N'ALTER ROLE db_owner ADD MEMBER [$(DW_USER)]');
END
GO

IF OBJECT_ID(N'ops.pipeline_metrics') IS NULL
CREATE TABLE ops.pipeline_metrics (
    run_id        NVARCHAR(250) NOT NULL,
    stage         NVARCHAR(100) NOT NULL,
    started_at    DATETIME2     NOT NULL,
    finished_at   DATETIME2     NULL,
    status        NVARCHAR(20)  NOT NULL,
    rows_in       BIGINT        NULL,
    rows_out      BIGINT        NULL,
    rows_rejected BIGINT        NULL,
    duration_sec  DECIMAL(10,2) NULL,
    CONSTRAINT pk_pipeline_metrics PRIMARY KEY (run_id, stage)
);
GO

IF OBJECT_ID(N'ops.watermarks') IS NULL
CREATE TABLE ops.watermarks (
    source_name     NVARCHAR(100) NOT NULL PRIMARY KEY,
    last_loaded_key NVARCHAR(100) NOT NULL,
    updated_at      DATETIME2     NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

-- Day 3: rows that failed the silver rules (one copy also kept as Parquet on HDFS)
IF OBJECT_ID(N'quarantine.events_rejected') IS NULL
CREATE TABLE quarantine.events_rejected (
    event_date     DATE           NOT NULL,
    reject_reason  NVARCHAR(50)   NOT NULL,
    event_time     NVARCHAR(100)  NULL,
    event_type     NVARCHAR(100)  NULL,
    product_id     NVARCHAR(100)  NULL,
    user_id        NVARCHAR(100)  NULL,
    price          NVARCHAR(100)  NULL,
    user_session   NVARCHAR(100)  NULL,
    _extra         NVARCHAR(MAX)  NULL,
    quarantined_at DATETIME2      NOT NULL
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'ix_events_rejected_date')
CREATE INDEX ix_events_rejected_date ON quarantine.events_rejected (event_date, reject_reason);
GO

-- Day 4: staging tables, loaded day by day from the silver layer (jobs/silver_to_warehouse.py)
IF OBJECT_ID(N'staging.events') IS NULL
CREATE TABLE staging.events (
    event_id      BIGINT         NOT NULL,
    event_date    DATE           NOT NULL,
    event_ts      DATETIME2(0)   NOT NULL,
    event_type    VARCHAR(10)    NOT NULL,
    product_id    BIGINT         NOT NULL,
    category_id   BIGINT         NULL,
    category_code VARCHAR(200)   NOT NULL,
    category_l1   VARCHAR(100)   NOT NULL,
    category_l2   VARCHAR(100)   NOT NULL,
    category_l3   VARCHAR(100)   NOT NULL,
    brand         VARCHAR(100)   NOT NULL,
    price         DECIMAL(12,2)  NOT NULL,
    user_id       BIGINT         NOT NULL,
    user_session  VARCHAR(64)    NULL,
    _extra        NVARCHAR(MAX)  NULL,
    loaded_at     DATETIME2(0)   NOT NULL
);
GO

IF NOT EXISTS (SELECT 1 FROM sys.indexes WHERE name = 'cix_staging_events_date')
CREATE CLUSTERED INDEX cix_staging_events_date ON staging.events (event_date);
GO

IF OBJECT_ID(N'staging.fx_rates') IS NULL
CREATE TABLE staging.fx_rates (
    rate_date      DATE          NOT NULL,
    effective_date DATE          NOT NULL,
    base           CHAR(3)       NOT NULL,
    quote          CHAR(3)       NOT NULL,
    rate           DECIMAL(18,8) NOT NULL,
    loaded_at      DATETIME2(0)  NOT NULL,
    CONSTRAINT pk_staging_fx_rates PRIMARY KEY (rate_date, quote)
);
GO

-- Day 5: monitoring tables and views
IF OBJECT_ID(N'ops.dbt_results') IS NULL
CREATE TABLE ops.dbt_results (
    run_id             NVARCHAR(150)  NOT NULL,
    unique_id          NVARCHAR(300)  NOT NULL,
    resource_type      NVARCHAR(20)   NOT NULL,
    status             NVARCHAR(20)   NOT NULL,
    execution_time_sec DECIMAL(10,3)  NULL,
    failures           INT            NULL,
    message            NVARCHAR(1000) NULL,
    recorded_at        DATETIME2(0)   NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_dbt_results PRIMARY KEY (run_id, unique_id)
);
GO

-- Task durations copied from Airflow by the rees46_perf_snapshot DAG (label = before / after)
IF OBJECT_ID(N'ops.task_durations') IS NULL
CREATE TABLE ops.task_durations (
    label        NVARCHAR(20)  NOT NULL,
    run_id       NVARCHAR(150) NOT NULL,
    logical_date DATE          NOT NULL,
    task_id      NVARCHAR(100) NOT NULL,
    state        NVARCHAR(20)  NULL,
    duration_sec DECIMAL(10,2) NULL,
    captured_at  DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_task_durations PRIMARY KEY (label, run_id, task_id)
);
GO

-- One row per daily run: rows in/out, rejected, duplicates, error rate and dbt test results
CREATE OR ALTER VIEW ops.v_daily_quality AS
SELECT
    m.run_id,
    m.rows_in                                              AS raw_rows,
    m.rows_out                                             AS silver_rows,
    m.rows_rejected                                        AS rejected_rows,
    m.rows_in - m.rows_out - m.rows_rejected               AS duplicate_rows,
    CAST(100.0 * m.rows_rejected / NULLIF(m.rows_in, 0) AS DECIMAL(9,4)) AS error_rate_pct,
    d.tests_pass, d.tests_warn, d.tests_fail,
    m.duration_sec                                         AS silver_duration_sec
FROM ops.pipeline_metrics m
LEFT JOIN (
    SELECT run_id,
           SUM(CASE WHEN status = 'pass' THEN 1 ELSE 0 END)            AS tests_pass,
           SUM(CASE WHEN status = 'warn' THEN 1 ELSE 0 END)            AS tests_warn,
           SUM(CASE WHEN status IN ('fail', 'error') THEN 1 ELSE 0 END) AS tests_fail
    FROM ops.dbt_results WHERE resource_type = 'test' GROUP BY run_id
) d ON d.run_id = m.run_id
WHERE m.stage = 'silver_events';
GO

-- Performance before/after: average and slowest time per task
CREATE OR ALTER VIEW ops.v_perf_by_task AS
SELECT label, task_id,
       COUNT(*)                         AS runs,
       CAST(AVG(duration_sec) AS DECIMAL(10,2)) AS avg_sec,
       MIN(duration_sec)                AS min_sec,
       MAX(duration_sec)                AS max_sec
FROM ops.task_durations
GROUP BY label, task_id;
GO

-- Performance before/after per day: does the run time grow as data accumulates?
CREATE OR ALTER VIEW ops.v_perf_by_day AS
SELECT logical_date,
       MAX(CASE WHEN label = 'before' AND task_id = 'dbt_build' THEN duration_sec END) AS dbt_before_sec,
       MAX(CASE WHEN label = 'after'  AND task_id = 'dbt_build' THEN duration_sec END) AS dbt_after_sec,
       MAX(CASE WHEN label = 'before' AND task_id = '__whole_run__' THEN duration_sec END) AS run_before_sec,
       MAX(CASE WHEN label = 'after'  AND task_id = '__whole_run__' THEN duration_sec END) AS run_after_sec
FROM ops.task_durations
GROUP BY logical_date;
GO

-- Day 6: streaming (jobs/stream/processor.py)
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'stream')
    EXEC(N'CREATE SCHEMA stream');
GO

IF OBJECT_ID(N'stream.event_metrics_minute') IS NULL
CREATE TABLE stream.event_metrics_minute (
    window_start  DATETIME2(0)  NOT NULL,
    event_type    VARCHAR(10)   NOT NULL,
    events        BIGINT        NOT NULL,
    revenue_usd   DECIMAL(18,2) NOT NULL,
    last_kafka_ts DATETIME2(3)  NULL,
    updated_at    DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_event_metrics_minute PRIMARY KEY (window_start, event_type)
);
GO

IF OBJECT_ID(N'quarantine.stream_events_rejected') IS NULL
CREATE TABLE quarantine.stream_events_rejected (
    batch_id       BIGINT        NOT NULL,
    reject_reason  NVARCHAR(50)  NOT NULL,
    event_id       NVARCHAR(100) NULL,
    event_time     NVARCHAR(100) NULL,
    event_type     NVARCHAR(100) NULL,
    product_id     BIGINT        NULL,
    user_id        BIGINT        NULL,
    price          DECIMAL(12,2) NULL,
    kafka_ts       DATETIME2(3)  NULL,
    quarantined_at DATETIME2(0)  NOT NULL DEFAULT SYSUTCDATETIME()
);
GO

IF OBJECT_ID(N'ops.stream_batches') IS NULL
CREATE TABLE ops.stream_batches (
    query_name      NVARCHAR(50)  NOT NULL,
    batch_id        BIGINT        NOT NULL,
    rows_in         BIGINT        NOT NULL,
    rows_valid      BIGINT        NOT NULL,
    rows_rejected   BIGINT        NOT NULL,
    min_kafka_ts    DATETIME2(3)  NULL,
    max_kafka_ts    DATETIME2(3)  NULL,
    avg_latency_sec DECIMAL(10,2) NULL,
    processed_at    DATETIME2(3)  NOT NULL DEFAULT SYSUTCDATETIME(),
    CONSTRAINT pk_stream_batches PRIMARY KEY (query_name, batch_id)
);
GO

-- Stream health, one row per minute of processing: throughput, rejects and latency
CREATE OR ALTER VIEW ops.v_stream_health AS
SELECT
    DATEADD(minute, DATEDIFF(minute, 0, processed_at), 0)      AS minute,
    COUNT(*)                                                   AS batches,
    SUM(rows_in)                                               AS rows_in,
    SUM(rows_rejected)                                         AS rows_rejected,
    CAST(SUM(rows_in) / 60.0 AS DECIMAL(10,1))                 AS rows_per_sec,
    CAST(AVG(avg_latency_sec) AS DECIMAL(10,2))                AS avg_latency_sec,
    MAX(avg_latency_sec)                                       AS max_latency_sec
FROM ops.stream_batches
GROUP BY DATEADD(minute, DATEDIFF(minute, 0, processed_at), 0);
GO

PRINT 'Warehouse ready';
GO
