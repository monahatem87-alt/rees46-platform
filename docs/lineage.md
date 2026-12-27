# Data lineage

Lineage is kept at two levels:

- **End to end (this page):** every hop from the Kaggle file to the dashboards, including the parts dbt cannot see (Spark, HDFS, Kafka).
- **Inside the warehouse (dbt docs):** `scripts\day7.ps1` writes `docs/dbt_docs.html`. It is one file that opens in any browser.
  - Click the blue graph button at the bottom right to see the lineage graph from `staging.events` to the two dashboards (dbt *exposures*).
  - Every model and column carries its description and tests.

## End to end

```mermaid
flowchart LR
    subgraph SRC[Sources]
        K[Kaggle 2019-Oct.csv<br/>REES46, 42M rows]
        FX[Frankfurter API<br/>USD to EUR/GBP]
    end
    subgraph LAND[Landing, local disk]
        L[data/landing/rees46_events<br/>event_date=*/ gzip CSV<br/>25% of users]
    end
    subgraph BRONZE[Bronze, HDFS raw]
        RE[/data/rees46/raw/events/]
        RF[/data/rees46/raw/fx/]
    end
    subgraph SILVER[Silver, HDFS Parquet]
        SE[/silver/events/]
        SF[/silver/fx_rates/]
        QH[/quarantine/events/]
    end
    subgraph DW[SQL Server rees46_dw]
        ST[staging.events<br/>staging.fx_rates]
        Q[quarantine.events_rejected]
        G[gold star schema<br/>fct_events, fct_sessions<br/>dim_date, dim_product, dim_user<br/>agg_daily_category_funnel<br/>agg_daily_product, agg_hourly_activity]
        BI[bi.* views<br/>one per visual]
        OPS[ops.pipeline_metrics<br/>ops.dbt_results<br/>ops.task_durations]
    end
    subgraph OUT[Dashboards]
        PBI[Power BI<br/>powerbi/REES46.pbip]
        ST2[Streamlit<br/>localhost:8501]
    end

    K -- "rees46_prepare_landing<br/>Spark, xxhash64(user_id) mod 4" --> L
    L -- "ingest_events<br/>WebHDFS" --> RE
    FX -- "ingest_fx" --> RF
    RE -- "raw_to_silver<br/>Spark: schema check, 8 rules, dedupe" --> SE
    RE -- "bad rows" --> QH
    RF --> SF
    QH --> Q
    SE -- "silver_to_warehouse<br/>Spark JDBC, per day" --> ST
    SF --> ST
    ST -- "dbt_build<br/>incremental, 50+ tests" --> G
    G -- dbt --> BI
    BI --> PBI
    G --> ST2
    OPS --> BI
    OPS --> ST2
```

## Streaming path

```mermaid
flowchart LR
    L[landing day] -- "rees46_stream_producer<br/>or day6.ps1" --> KF[Kafka topic<br/>rees46.events<br/>3 partitions]
    KF -- "stream-processor<br/>Spark Structured Streaming<br/>every 10 s, dedupe by event_id" --> P[/stream/events/ Parquet/]
    KF --> M[stream.event_metrics_minute]
    KF --> QS[quarantine.stream_events_rejected]
    KF --> B[ops.stream_batches<br/>batch_id = exactly once]
    M --> ST2[Streamlit<br/>Live stream tab]
    B --> V[ops.v_stream_health] --> ST2
```

## How each hop can be traced

| Hop | Where to look |
|---|---|
| Which file, day and rows each daily run read | `ops.pipeline_metrics` (`run_id`, `stage`, rows in/out), `ops.watermarks` |
| Why a row was dropped | `quarantine.events_rejected.reject_reason` (8 rules), plus the HDFS copy under `/quarantine/` |
| New or missing source columns | `_extra` JSON column in silver, and the schema note in the task log |
| Warehouse models and tests | dbt docs graph (`docs/dbt_docs.html`), `ops.dbt_results`, failing rows in schema `dq_failures` |
| Which visual uses which table | dbt exposures `rees46_dashboard` and `rees46_power_bi` (`dbt/models/exposures.yml`) |
| Streaming batches | `ops.stream_batches` (one row per Kafka micro-batch, offsets and latency) |
