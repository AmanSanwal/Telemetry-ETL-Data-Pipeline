import json
from datetime import datetime
from pathlib import Path

import duckdb
import pandas as pd

REQUIRED_FIELDS = {"event_id", "timestamp", "service_name", "status", "latency_ms", "tokens_processed"}
VALID_STATUSES = {"SUCCESS", "TIMEOUT", "ERROR"}


def validate_record(raw_line: str) -> tuple[bool, dict | None, str | None]:
    """Validate JSON syntax, required schema fields, and domain constraints."""
    try:
        record = json.loads(raw_line)
    except json.JSONDecodeError as exc:
        return False, None, f"MALFORMED_JSON: {exc}"

    if not isinstance(record, dict):
        return False, None, "INVALID_TYPE: Expected JSON object"

    missing = REQUIRED_FIELDS - record.keys()
    if missing:
        return False, record, f"MISSING_FIELDS: {sorted(missing)}"

    if not record.get("event_id") or not record.get("service_name"):
        return False, record, "NULL_REQUIRED_VALUE: event_id or service_name is null/empty"

    if record.get("status") not in VALID_STATUSES:
        return False, record, f"INVALID_STATUS: {record.get('status')}"

    try:
        latency = float(record["latency_ms"])
        tokens = int(record["tokens_processed"])
        datetime.fromisoformat(str(record["timestamp"]).replace("Z", "+00:00"))
    except (ValueError, TypeError) as exc:
        return False, record, f"TYPE_CAST_ERROR: {exc}"

    if latency < 0 or tokens < 0:
        return False, record, f"RANGE_VIOLATION: latency={latency}, tokens={tokens}"

    return True, record, None


def run_etl_pipeline(
    raw_file: str = "data/raw/events_2026_03_15.jsonl",
    quarantine_file: str = "data/quarantine/rejected_events.jsonl",
    db_path: str = "data/warehouse.duckdb",
    sql_path: str = "sql/transformations.sql",
) -> None:
    valid_records = []
    quarantined_records = []

    # 1. Extract & Validate (Bronze -> Staging / Quarantine)
    with open(raw_file, "r", encoding="utf-8") as f:
        for line_num, line in enumerate(f, start=1):
            stripped = line.strip()
            if not stripped:
                continue
            is_valid, parsed, reason = validate_record(stripped)
            if is_valid and parsed is not None:
                valid_records.append(parsed)
            else:
                quarantined_records.append(
                    {"line_num": line_num, "reason": reason, "raw_payload": stripped}
                )

    Path(quarantine_file).parent.mkdir(parents=True, exist_ok=True)
    with open(quarantine_file, "w", encoding="utf-8") as qf:
        for item in quarantined_records:
            qf.write(json.dumps(item) + "\n")

    print(f"[Extract & Validate] Valid: {len(valid_records)} | Quarantined: {len(quarantined_records)}")

    # 2. Load & Transform in DuckDB (Staging -> Silver -> Gold)
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(db_path)

    staging_df = pd.DataFrame(valid_records)
    con.register("staging_valid_events", staging_df)

    # Persist Bronze raw valid snapshot as well
    con.execute("CREATE TABLE IF NOT EXISTS bronze_valid_events AS SELECT * FROM staging_valid_events WHERE 1=0;")
    con.execute("INSERT INTO bronze_valid_events SELECT * FROM staging_valid_events;")

    with open(sql_path, "r", encoding="utf-8") as sf:
        con.execute(sf.read())

    # 3. Post-Load Quality Assertions
    dup_count = con.execute(
        "SELECT COUNT(*) - COUNT(DISTINCT event_id) FROM silver_events;"
    ).fetchone()[0]
    assert dup_count == 0, f"Data quality check failed: {dup_count} duplicate event_ids in silver_events"

    gold_summary = con.execute("SELECT * FROM gold_daily_service_metrics;").fetchdf()
    print("\n[Gold Layer Summary]")
    print(gold_summary.to_string(index=False))

    con.close()


if __name__ == "__main__":
    run_etl_pipeline()
