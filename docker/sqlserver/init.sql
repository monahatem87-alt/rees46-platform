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

PRINT 'Warehouse ready';
GO
