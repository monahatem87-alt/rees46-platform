# Data sources

| Source | Type | Link | Licence |
| --- | --- | --- | --- |
| REES46 eCommerce behavior data (multi-category store) | Batch, CSV per month | https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store | "Data files © Original Authors" (Kaggle page). Used for study only, with the source cited; data files are never committed to git |
| Frankfurter exchange rates | REST API, `GET /v2/rates?date=&base=USD&quotes=EUR,GBP` | https://frankfurter.dev | Open source, no API key, commercial use allowed, attribution appreciated (https://frankfurter.dev/license/) |
| Live events | Kafka topic `rees46.events` | Replayed from the REES46 sample by the event producer (day 6) | n/a |

## Sampling (to stay under 2 GB and fit a laptop)

- Month: October 2019 only (`2019-Oct.csv`, about 42.4 million events).
- Users: keep about 25% of users, with **all** their events:
  `abs(hash(user_id)) % 4 == 0`.
- Why by user and not by event: sampling events (for example 20% of views)
  breaks the view -> cart -> purchase funnel and makes conversion rates wrong.
  Sampling whole users keeps every user's journey complete.
- Expected size: about 10 million rows, about 1.3 GB (to be measured on day 2
  and written here).
- If the laptop struggles: use `% 10 == 0` (about 10% of users, about 4 million rows).

## Known data issues

**Cart events are incomplete in the source.** In the real October sample, some categories
have far fewer `cart` events than `purchase` events, which is impossible in a real
view -> cart -> purchase journey. Examples from `gold.agg_daily_category_funnel`
(whole month, 25% user sample):

| category_l1 | carts | purchases |
| --- | --- | --- |
| apparel | 13 | 2,014 |
| furniture | 617 | 2,053 |

So the store did not log every add-to-cart (or customers could buy without one).
Consequences in this project:
- funnel metrics use **view -> purchase** (`view_to_purchase_rate`), which is reliable;
- cart -> purchase rates per category are never shown without this note;
- `fct_sessions.reached_cart` means "a cart event was logged", not "the user used the cart";
- this is a property of the source, not a pipeline error: the quarantine rules do not
  (and should not) reject a purchase without a cart.

## Measured numbers (fill in on days 2 and 3)

| Layer | Rows | Size |
| --- | --- | --- |
| Raw sample | | |
| Silver | | |
| Quarantine | | |
| Duplicates removed | | |
| Gold (SQL Server fact) | | |
