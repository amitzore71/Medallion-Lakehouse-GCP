# Backfill Examples

## Trigger backfill DAG from Airflow UI
Use DAG `dag_backfill_controller` with JSON config:

```json
{
  "dataset": "orders_clean",
  "start_date": "2025-01-01",
  "end_date": "2025-01-07",
  "chunk_days": 1,
  "max_parallel_partitions": 3,
  "include_bronze": true,
  "include_silver": true,
  "include_gold": true
}
```

## Backfill only Gold corrections
```json
{
  "dataset": "fct_orders",
  "start_date": "2025-02-01",
  "end_date": "2025-02-03",
  "chunk_days": 1,
  "max_parallel_partitions": 2,
  "include_bronze": false,
  "include_silver": false,
  "include_gold": true
}
```

## Safety behavior
- Fails if date range is larger than 120 days.
- Fails if chunk plan is too large for a single run.
- Uses `backfill_pool` to isolate historical processing from SLA-critical runs.
