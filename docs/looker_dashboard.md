# Looker Studio Dashboard Blueprint

## Data sources
- `lakehouse_telemetry.mart_pipeline_runtime_daily`
- `lakehouse_telemetry.mart_pipeline_cost_daily`
- `lakehouse_telemetry.mart_sla_delivery_daily`
- `lakehouse_telemetry.vw_pipeline_cost_per_success`

## Required charts
1. Cost per DAG per day (stacked bar).
2. Cost per successful task trend (line).
3. Average runtime per DAG (line).
4. SLA on-time percentage by DAG (scorecard + table).
5. Top expensive pipelines (table with 30-day filter).

## Portfolio screenshot checklist
- Show baseline period and optimized period side by side.
- Highlight percentage deltas in spend and runtime.
- Include SLA on-time metric in same frame to show no reliability tradeoff.
