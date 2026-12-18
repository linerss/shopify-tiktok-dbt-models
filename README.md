# Shopify, TikTok Shop, and TikTok Ads dbt models

Reference dbt models for loading Shopify, TikTok Shop, and TikTok Ads into Snowflake
without double counting orders, losing refunds, or tripping over duplicate line items.

These are working models, genericized for release. Store names are placeholders
(`Store A` through `Store G`). There is no customer contact data and no sample data.

## The three things that actually bite

**Staging is append-only and that is on purpose.** The connector resends snapshots for
old orders, so staging holds more than one row per line item by design. A uniqueness test
there fails forever. Current-state uniqueness belongs in the intermediate layer, ordered
by business update time and then load time.

**A connector can change how it serializes an id.** One of ours started sending line item
ids as decimal strings partway through, so the same line item existed under two different
string keys either side of that date. The staging models cast ids to a single
representation before anything builds a key from them. If your order counts drift and
nothing else explains it, check the format of your ids across the change window.

**Shipping refunds can be counted twice.** The same refunded shipping can appear in a
refund shipping row and again in an order adjustment. Pick one canonical representation
and test for it rather than passing both downstream.

## Layout

```
models/1_staging/          one adapter per connector, per object
models/2_intermediate/     deduplication, refund logic, statement transactions
models/2_intermediate/snapshots/  SCD Type 1 current-state and Type 2 history views
models/3_analytics/        TikTok Shop fees, TikTok Ads, GMV Max, affiliate, inventory
macros/                    store mappings and helpers
snapshots/                 dbt snapshots for Shopify and TikTok Shop order state
tests/                     id format and uniqueness tests
```

Staging models come in pairs, one per connector, feeding the same intermediate layer.
That is a connector migration: Store A through Store F currently read Airbyte staging,
Daton staging remains for any store that has not moved, and downstream models never
learn there are two physical sources.

## Snapshots and SCD Type 1 / Type 2

`snapshots/` tracks change over time with dbt snapshots:

- `snap_shopify_order_line_items`
- `snap_shopify_shipping_line_items`
- `snap_tiktok_order_line_items`

Each snapshot first reduces staging to one row per unique key, then records versions with
`dbt_valid_from` / `dbt_valid_to`.

Downstream views:

| Model | Role |
| --- | --- |
| `int_shopify_order_line_items_current` | SCD Type 1: `where dbt_valid_to is null` |
| `int_shopify_order_line_items_history` | SCD Type 2: every order-line version |
| `int_shopify_shipping_line_items_current` | SCD Type 1 shipping lines |
| `int_shopify_shipping_line_items_history` | SCD Type 2 shipping lines |
| `int_tiktok_orders_current` | SCD Type 1 TikTok Shop orders |
| `int_tiktok_order_status_history` | SCD Type 2 TikTok order status windows |

Existing sale intermediates (`int_shopify_order_line_items`, `int_tiktok_order_line_items`,
and the shipping counterparts) still read staging. Snapshot current-state views are the
durable "what is true now" contract; history views answer "what changed, and when".
See [docs/snapshots.md](docs/snapshots.md).

## TikTok Ads, GMV Max, affiliate, and inventory

TikTok Ads models read Marketing API / Airbyte-style raw tables:

- daily campaign performance at campaign / ad group / country / day grain, with spend,
  impressions, clicks, conversions, conversion value, and derived CTR, CPC, CPM, and ROAS
- GMV Max campaign spend versus attributed TikTok Shop GMV and orders
- affiliate / creator attributed GMV and commission (`creator_id` only)
- TikTok Shop inventory by SKU and warehouse

## Shopify customer journey

`stg_shopify_customer_journey` builds order-level attribution from GraphQL
`customer_journey_summary` (first visit and last visit UTM parameters, landing page,
referrer, source) and falls back to REST `landing_site`, `referring_site`, `source_name`,
and note-attribute UTMs.

## Resilient Shopify and TikTok API ingestion

These models assume raw tables already landed. The ingestion job that fills those tables
should treat Shopify and TikTok APIs as unreliable networks, not as file drops.

**Use the right API for the resource size.** Shopify REST Admin is enough for small
objects and webhook catch-up. For orders, products, and other large connections, start a
GraphQL Bulk Operation, poll until the JSONL file is ready, and load that file. TikTok
Shop and TikTok Marketing APIs paginate; never assume a single response is complete.

**Honor rate limits.** On HTTP 429 or 5xx, retry with exponential backoff and jitter.
If the response includes `Retry-After`, wait at least that many seconds before the next
attempt. Cap retries and park the failed window rather than spinning.

**Paginate with the cursor the API gives you.** Shopify REST uses the `Link` header
(`rel="next"`). GraphQL uses `pageInfo.hasNextPage` and `endCursor`. TikTok uses
`page_token` / `cursor` fields. Persist the cursor with the watermark so a crash resumes
mid-resource instead of restarting the day.

**Checkpoint per resource, per store.** Keep a watermark of the last successfully loaded
`updated_at` (or TikTok `update_time`) for each store and object. Advance the watermark
only after the batch is committed. Overlap the window by a few minutes so late updates
are not missed; staging and snapshots absorb the duplicates.

**Stage, then merge.** Land each API page or bulk file into a staging table keyed by
store, resource id, and extract batch. Deduplicate in SQL, then merge into the raw table.
Reloading the same batch must be idempotent: same keys, same payload, no extra rows.

**Reload intraday windows in a transaction.** For finance-sensitive objects (orders,
refunds, statements, ads reports), delete-and-insert or merge the affected store-day
inside one transaction. Readers then see either the previous complete window or the new
one, never a half-written day.

**Keep PII out of the warehouse contract.** Extract only the fields the models need.
This project drops email, name, phone, and street address at staging.

## Run it

1. Copy `profiles.yml.example` to `~/.dbt/profiles.yml` and fill in Snowflake credentials.
2. Replace the store mappings macros with your own stores and source tables.
3. Point `models/sources.yml` at your raw tables.
4. Install packages and build:

```bash
dbt deps
dbt snapshot
dbt run
dbt test
```

CI installs `dbt-snowflake`, runs YAML and SQL validation, then `dbt parse` and
`dbt compile` against the dummy `ci` target. Parse does not need a warehouse.
Compile uses an in-process Snowflake mock so incremental models can resolve without a
real account.

Every multi-store key includes the store. Platform ids are not guaranteed unique across
stores and that assumption is expensive to unwind later.

## What is not here

No customer contact data. Email, name, phone and street address are removed from every
select, with a comment where they were. Country and province codes remain, since fee and
refund analysis needs geography but not identity. No sample data and no client data.

## Honest notes

Snowflake dialect. Sources are yours, so validate against your own numbers after pointing
the project at real raw tables. Schema tests describe the intended grain; they run after
the warehouse objects exist.

## License

MIT. See LICENSE.
