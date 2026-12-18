# Snapshots, SCD Type 1, and SCD Type 2

## The problem these solve

The intermediate models pick a current row with `qualify row_number() ... = 1` over an
append-only staging table. That works, but it leans on staging keeping every version the
connector ever sent. Rebuild staging, change a retention setting, or switch connectors and
the answer quietly changes.

`int_tiktok_shipping_line_items` is the clearest case. It orders **ascending** to keep the
earliest record, because the first version preserves the original sale economics before
later edits. That logic is correct and it is completely dependent on staging never being
rebuilt. Nothing in the code says so.

A snapshot makes that durable. dbt writes `dbt_valid_from` and `dbt_valid_to` and keeps
the version history in its own table, so "the first version we saw" and "the version as of
last Tuesday" become things you can select rather than things you hope survived.

## Snapshot the deduplicated row, not raw staging

A dbt snapshot expects one row per `unique_key` per run. Staging holds many. Point a
snapshot straight at staging and it compares a key against itself and records nonsense.

So each snapshot reduces to the current row first, using the same partition and ordering
its intermediate model uses, and then lets dbt track changes across runs. If you change a
dedup key in an intermediate model, change it in the matching snapshot too. They are a
pair.

Shopify snapshots union Daton staging (stores not yet migrated) with Airbyte staging
(Store A through Store F), matching the intermediate union.

## Lineage

```
stg_shopify_order_line_items  ─┐
stg_airbyte_shopify_order_line_items ─┴─> snap_shopify_order_line_items
                                            ├─> int_shopify_order_line_items_current   (SCD Type 1)
                                            └─> int_shopify_order_line_items_history   (SCD Type 2)

stg_shopify_shipping_line_items ─┐
stg_airbyte_shopify_shipping_line_items ─┴─> snap_shopify_shipping_line_items
                                            ├─> int_shopify_shipping_line_items_current
                                            └─> int_shopify_shipping_line_items_history

stg_tiktok_order_line_items ─> snap_tiktok_order_line_items
                                  ├─> int_tiktok_orders_current
                                  └─> int_tiktok_order_status_history
```

Existing `int_*` sale models still read staging so current production logic stays intact.
The snapshot current-state and history views are the durable SCD contract.

## SCD Type 1: current state

Type 1 keeps only the latest version. The current-state views filter the open snapshot row:

```sql
from {{ ref('snap_shopify_order_line_items') }}
where dbt_valid_to is null
```

That is the row reporting should use when it wants "what is true now" without scanning
append-only staging.

## SCD Type 2: history

Type 2 keeps every version. History views expose `dbt_valid_from`, `dbt_valid_to`, and
`is_current`. `int_tiktok_order_status_history` also lags `previous_order_status` so a
status change is a row you can filter, not a reconstruction from staging batches.

Point-in-time read:

```sql
select *
from {{ ref('int_shopify_order_line_items_history') }}
where dbt_valid_from <= '<AS_OF_TIMESTAMP>'
  and (dbt_valid_to is null or dbt_valid_to > '<AS_OF_TIMESTAMP>')
```

## Why marts still prefer current state

Carrying validity windows into every mart join means every aggregate needs a point-in-time
filter, and one forgotten `where` clause silently doubles revenue. History stays queryable
in the snapshot and history models. Dashboards that only need today's numbers read Type 1.

## When you will be glad history exists

- A number changed and nobody can say when or why. The snapshot has the before and after.
- Finance restates a prior period and you need the values as they were at close.
- A connector migration lands and you want to prove the new source agrees with the old one
  on records that existed before the cutover.

## Running them

```bash
dbt snapshot            # before dbt run, so current-state views see the latest open row
dbt run
dbt test
```

Snapshots only capture what exists when they run. They record change going forward, not
change that already happened, so the sooner one is in place the more history it holds.
