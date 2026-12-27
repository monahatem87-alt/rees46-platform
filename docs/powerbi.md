# Power BI report

The report answers the three business questions from the warehouse.

- **Report:** `powerbi/REES46.pbip`, a Power BI project (folder format).
- **Data:** it imports the ten small `bi.*` views that dbt builds, one view per visual.
- **Speed:** the import takes a few seconds, because the heavy work already ran in SQL Server.

| Page | Question | Visuals |
|---|---|---|
| 1 Funnel | Where do shoppers drop off between viewing and buying? | 6 KPI cards, session funnel, view to purchase rate by category |
| 2 Revenue drivers | Which categories and brands bring the revenue? | top 15 categories, top 15 brands, revenue per day |
| 3 Timing and missed demand | When do people buy, and which popular products do not sell? | weekday × hour matrix, 25 products with many views and few purchases |
| 4 Quality and performance | Can we trust the numbers, and did the tuning work? | rejected / duplicate / failed-test cards, before vs after chart, one row per daily run |

> **Tested here vs on your PC.** Power BI Desktop runs only on Windows, so it could not be opened in the build environment. These checks did pass:
> - The model was loaded with Microsoft's own TMDL library (Microsoft.AnalysisServices).
> - Every report file passed Microsoft's published JSON schemas.
> - `tests/test_powerbi.py` checks that every visual and measure names a real column.
> - The column lists were compared with the real `bi` views.
>
> If something still does not open, use the manual way below. It takes about 20 minutes.

## Open the ready-made report (about 2 minutes)

1. Run `scripts\day7.ps1` first. It builds the `bi` views and tries to open the report for you.
2. If the report did not open, double-click `powerbi\REES46.pbip`.
3. When Power BI asks for credentials for `localhost,14330;rees46_dw`:
   1. Choose **Database** on the left.
   2. User name: `dw_etl`.
   3. Password: the `DW_PASSWORD` line in your `.env`.
   4. Click **Connect**.
4. If it then says the encrypted connection failed, click **OK** to connect without encryption. This is normal, because the SQL Server in Docker uses a self-signed certificate.
5. Click **Refresh** on the Home ribbon. All four pages fill.

If Power BI Desktop says the project needs a preview feature, turn these on and reopen the file:

- Go to File → Options and settings → Options → Preview features.
- Turn on "Power BI Project (.pbip) save option".
- Turn on "Store semantic model using TMDL format".
- Turn on "Store reports using enhanced metadata format (PBIR)".

To point at another server or database, go to Home → Transform data → Edit parameters and change `DwServer` and `DwDatabase`.

To save a single file to submit, use File → Save as → `.pbix`.

## Manual way (fallback)

**1. Load the data**

1. Go to Home → Get data → SQL Server.
2. Server: `localhost,14330`. Database: `rees46_dw`. Mode: **Import**.
3. Credentials: Database, `dw_etl` + the password, as above.
4. In the Navigator, tick these 10 views under `bi`:
   - `v_kpi`
   - `v_session_funnel`
   - `v_category_funnel`
   - `v_category_revenue`
   - `v_brand_revenue`
   - `v_daily_revenue`
   - `v_hourly_purchases`
   - `v_missed_demand`
   - `v_quality`
   - `v_performance`
5. Click **Load**.

**2. Add the measures**

Select a table, then use Modeling → New measure, and paste:

```DAX
Revenue USD = SUM('bi v_kpi'[revenue_usd])
View to purchase = MAX('bi v_kpi'[view_to_purchase])
Category view to purchase = DIVIDE(SUM('bi v_category_funnel'[purchases]), SUM('bi v_category_funnel'[views]))
```

Set the format to `%` for the two rates.

Power BI names imported tables `bi v_kpi` and so on. Use the name you see in the Data pane.

**3. Build the visuals, one page per question**

Page 1:

- 6 **Card** visuals: `v_kpi` events, users, sessions, purchases, Revenue USD, View to purchase.
- A **Funnel**: Category = `v_session_funnel[step]`, Values = `sessions`.
- A **Clustered bar chart**: Y axis = `v_category_funnel[category_l1]`, X axis = Category view to purchase.

Page 2:

- A **Clustered bar chart**: `v_category_revenue[category]` by `revenue_usd`.
- A second **Clustered bar chart**: `v_brand_revenue[brand]` by `revenue_usd`.
- A **Line chart**: `v_daily_revenue[full_date]` by `revenue_usd`.

Page 3:

- A **Matrix**: Rows = `v_hourly_purchases[day_name]`, Columns = `event_hour`, Values = `purchases`.
- Select `day_name`, then Column tools → Sort by column → `day_of_week`.
- A **Table** with all columns of `v_missed_demand`.

Page 4:

- A **Table** with `v_quality` columns.
- A **Clustered column chart**: X = `v_performance[task_id]`, Legend = `label`, Y = `avg_sec`.

## How it was built

`powerbi/build_pbip.py` writes the whole project from one Python description of tables, measures and visuals. To change a visual, edit that file and run `python powerbi/build_pbip.py`. Hand edits to the generated JSON are lost the next time it runs. The views live in `dbt/models/bi/`, and dbt lists the report as an exposure, so the report shows up at the end of the lineage graph in the dbt docs.
