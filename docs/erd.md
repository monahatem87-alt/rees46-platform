# Gold star schema (SQL Server, schema `gold`)

Built by dbt from `staging.events` and `staging.fx_rates` (see `dbt/models`).
GitHub draws this diagram automatically. To export a picture, paste it into https://mermaid.live.

```mermaid
erDiagram
    dim_date ||--o{ fct_events : "date_key"
    dim_product ||--o{ fct_events : "product_id"
    dim_user ||--o{ fct_events : "user_id"
    dim_event_type ||--o{ fct_events : "event_type"
    dim_user ||--o{ fct_sessions : "user_id"
    dim_date ||--o{ fct_sessions : "date_key"
    dim_date ||--o{ agg_daily_category_funnel : "date_key"

    fct_events {
        bigint event_id PK "hash of the event's columns"
        int date_key FK
        date event_date
        datetime2 event_ts
        int event_hour
        varchar event_type FK
        bigint product_id FK
        bigint user_id FK
        varchar user_session
        decimal price_usd
        decimal price_eur "USD x that day's ECB rate"
        decimal price_gbp
    }
    dim_date {
        int date_key PK "yyyymmdd"
        date full_date
        varchar day_name
        int day_of_week "1 = Monday"
        int is_weekend
        int week_of_month
    }
    dim_product {
        bigint product_id PK
        bigint category_id
        varchar category_code
        varchar category_l1
        varchar category_l2
        varchar category_l3
        varchar brand
        decimal latest_price_usd
        date first_seen_date
        datetime2 latest_event_ts "time of the event the attributes come from"
    }
    dim_user {
        bigint user_id PK
        date first_seen_date
        date last_seen_date
        int sessions
        int is_buyer
    }
    dim_event_type {
        varchar event_type PK
        tinyint funnel_step "1 view, 2 cart, 3 purchase"
        varchar event_label
    }
    fct_sessions {
        varchar user_session PK
        bigint user_id FK
        int date_key FK
        datetime2 session_start
        int duration_sec
        int views
        int carts
        int purchases
        decimal revenue_usd
        int converted
    }
    agg_daily_category_funnel {
        int date_key FK
        varchar category_l1
        int views
        int carts
        int purchases
        decimal revenue_usd
        int active_users
        decimal view_to_purchase_rate
    }
```

## Grain and load type

| Table | Grain | Load |
| --- | --- | --- |
| `fct_events` | one event | incremental, one day per Airflow run (the day is deleted, then inserted again, so reruns are safe) |
| `fct_sessions` | one session | incremental: sessions with events on the run's day |
| `agg_daily_category_funnel` | day x top-level category | incremental: the run's day |
| `dim_product` | one product, latest attributes (SCD type 1) | incremental: products seen on the run's day |
| `dim_user` | one sampled user | incremental: users active on the run's day |
| `dim_date` | one day with events | incremental: the run's day |
| `dim_event_type` | one funnel step | dbt seed (CSV in git) |

## Which table answers which business question

| Question | Tables |
| --- | --- |
| Where do users drop off between view, cart and purchase? | `fct_sessions` (reached_cart, converted), `agg_daily_category_funnel` |
| Which categories and brands drive revenue? | `fct_events` + `dim_product` |
| When do users buy (hour, weekday), and where is demand missed (many views, few purchases)? | `fct_events` (event_hour) + `dim_date`, `agg_daily_category_funnel` |
