import json
import random
from datetime import datetime, timedelta
from pathlib import Path


def generate_raw_events(output_path: str = "data/raw/events_2026_03_15.jsonl", n_records: int = 500) -> None:
    Path(output_path).parent.mkdir(parents=True, exist_ok=True)
    services = ["rag-retriever", "ticket-api", "embedding-worker", "escalation-router"]
    statuses = ["SUCCESS", "SUCCESS", "SUCCESS", "TIMEOUT", "ERROR"]
    base_time = datetime(2026, 3, 15, 8, 0, 0)

    records = []
    for i in range(1, n_records + 1):
        event_id = f"evt_{i:05d}"
        ts = (base_time + timedelta(seconds=i * 12)).isoformat() + "Z"
        service = random.choice(services)
        status = random.choice(statuses)
        latency_ms = round(random.uniform(15.0, 850.0), 2)

        # Inject intentional data quality anomalies (~6% of records)
        if i % 37 == 0:
            latency_ms = -45.0  # Invalid negative latency
        elif i % 43 == 0:
            service = None  # Missing required field
        elif i % 53 == 0:
            status = "UNKNOWN_CODE"  # Invalid enum value

        record = {
            "event_id": event_id,
            "timestamp": ts,
            "service_name": service,
            "status": status,
            "latency_ms": latency_ms,
            "tokens_processed": random.randint(50, 2000),
        }
        records.append(json.dumps(record))

        # Inject intentional duplicate event_ids (~4% of records)
        if i % 25 == 0:
            records.append(json.dumps(record))

    # Inject a corrupted JSON line
    records.append('{"event_id": "evt_corrupt", "timestamp": "2026-03-15T10:00:00Z", broken_json')

    with open(output_path, "w", encoding="utf-8") as f:
        for line in records:
            f.write(line + "\n")

    print(f"Generated {len(records)} raw log lines at {output_path}")


if __name__ == "__main__":
    generate_raw_events()
