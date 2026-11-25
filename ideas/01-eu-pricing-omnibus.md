# EU: Discount claims vs. the 30-day lowest price (Omnibus Directive)

## The scenario

**The rule.** Since 28 May 2022, Article 6a of the EU Price Indication Directive (98/6/EC), inserted by the Omnibus Directive (EU) 2019/2161, requires that any announcement of a price reduction state the prior price: the lowest price the trader applied in at least the 30 days before the reduction.

**Why it matters.**
- The Court of Justice of the EU (Case C-330/23, Aldi Süd, 26 September 2024) confirmed that a percentage reduction must be calculated from the 30-day lowest price, not the most recent price.
- Denmark's consumer ombudsman found products on sale so often (a dining chair for 72 of 112 days) that the stated "normal price" was more theoretical than real.
- Typical failure: a "was" price of €149 that wasn't actually charged in the prior 30 days. The legal reference was €99, so the real reduction was about 10%, not 40%.

**The fictional company.** "Nordvolt", an electronics retailer selling in Germany, Poland and France.
- The pricing app runs on Postgres. `products` holds the current price per SKU and country; the price is overwritten in place.
- Prices change several times a day (competitor matching, flash tests).
- Marketing creates promotions in a `promotions` table, each with a "was" price and a promo price.

**The problem.** Postgres only knows today's price, so the history needed to prove compliance doesn't exist anywhere. A nightly export misses a 4-hour drop to €99 at 10:00 that was reverted at 14:00, which is exactly the price a regulator would use.

## Why each piece is needed

**CDC (Redpanda Connect `postgres_cdc`)**
- Records every price `UPDATE`, including intraday changes that polling or nightly snapshots miss.
- No changes to the pricing app and no database triggers; reads the database's change log instead of loading production with analytic queries.
- Deletes (a product delisted) arrive as explicit events.

**Iceberg (Iceberg-enabled topics)**
- Regulators can ask for evidence months later. History lives in cheap object storage and outlasts topic retention.
- Open format: legal or data teams can audit with their own tools (Spark, Athena, Snowflake).

**Redpanda SQL**
- The compliance check runs the moment a promotion goes live. The 30-day low must include changes from the last few minutes (still in the topic, not yet in Iceberg) plus older history (in Iceberg).
- One query returns live records and Iceberg-committed history together, with no overlap. Without it: a warehouse plus a stitching job.
- PostgreSQL-compatible, so analysts use `psql` or their BI tool.

## Trade-offs to be honest about

- For one store with a few hundred SKUs, a price-history table filled by a Postgres trigger is enough. The architecture is justified with many SKUs, multiple countries, frequent repricing, long audit retention, and a rule that analytics must not run on the operational database.
- Platform constraints:
  - Redpanda SQL requires a BYOC cluster on AWS or GCP, an external Iceberg REST catalog, and topics with a schema registered in Schema Registry.
  - Redpanda SQL is read-only (no `INSERT`, `UPDATE`, `DELETE`).
- Store price changes as an append-only event log rather than a current-state table. The regulation needs the full history anyway; today's price is the latest event per SKU.

## Possible demo shape

1. **Source:** Postgres with `products(sku, country, price, price_effective_at)` and `promotions(promo_id, sku, country, was_price, promo_price, starts_at)`, plus a script that reprices SKUs. Setting `price_effective_at` to simulated past timestamps builds "30 days" of history in minutes.
2. **Pipeline:** `postgres_cdc` → mapping that flattens each change → `schema_registry_encode` → Iceberg-enabled topics `price_changes` and `promotions`.
3. **Queries:** 30-day reference price per SKU; compliance check flagging "was" prices above the 30-day low; full price timeline for one SKU (auditor view).
4. **Key moment:** drop a price now (still in the topic), then launch a promo using the old "was" price. The check flags it immediately because the query spans live and historical data.
5. **Bonus:** a second Connect pipeline using the Iceberg output with CDC upserts for a `products_current` table, queried from DuckDB or Spark to show the open format.

## The hard part

Writing the 30-day minimum correctly against an event log (which timestamp counts, overlapping promos, progressive reductions).

## Data availability

No public dataset was identified for this scenario. Plan on synthetic price changes and promotions.

## Sources

- [EU Omnibus 30-day lowest price rule (Makeinfluence)](https://www.makeinfluence.com/en/academy/eu-omnibus-directive-30-day-lowest-price-rule-for-influencer-discount-codes)
- [EU Omnibus compliance monitoring (PageCrawl)](https://pagecrawl.io/blog/eu-omnibus-30-day-lowest-price-monitoring)
- [European Commission guidance on Article 6a (RPC)](https://rpclegal.com/snapshots/consumer/spring-2022/european-commission-publishes-guidance-on-price-promotions-under-the-omnibus-directive)
- [Redpanda SQL: Query Iceberg-enabled topics](https://docs.redpanda.com/cloud-data-platform/sql/query-data/)
