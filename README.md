# Telemetry & Event ETL Data Pipeline

An end-to-end local ETL data pipeline built with **Python**, **SQL**, and **DuckDB** following a multi-layer (**Bronze → Silver → Gold**) warehouse architecture.

## Architecture
1. **Extract & Validate (`pipeline.py`):** Ingests raw JSONL telemetry logs, enforces required schema fields, validates data types and value bounds, and routes malformed or out-of-range records to a quarantine log (`data/quarantine/rejected_events.jsonl`).
2. **Deduplicate & Curate (`sql/transformations.sql`):** Uses SQL CTEs and `ROW_NUMBER()` window functions to deduplicate events by `event_id` and load clean records into `silver_events`.
3. **Analytical Marts (`gold_daily_service_metrics`):** Aggregates daily request throughput, SLA success rates, average/p95 latencies (`PERCENTILE_CONT`), and 7-day rolling p95 latency trends per service.
4. **Automated Quality Assertions:** Verifies zero primary-key duplicates post-load before publishing analytical outputs.

## Quickstart
```bash
pip install -r requirements.txt
python generate_events.py
python pipeline.py
