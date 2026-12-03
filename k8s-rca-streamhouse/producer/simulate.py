"""Write the dummy topics and, if Kafka is configured, produce them.

The files under data/ are the hackathon fixture. The dashboard does not read
them; it rebuilds the same scenario in process. Produce to Kafka only after
the Flink source tables exist so the JSON matches the table format.

    python producer/simulate.py
    KAFKA_BOOTSTRAP=... KAFKA_API_KEY=... KAFKA_API_SECRET=... python producer/simulate.py
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from producer.scenario import build_scenario, topic_records

DATA = ROOT / "data"


def write_files(scenario: dict, topics: dict[str, list[dict]]) -> None:
    DATA.mkdir(exist_ok=True)
    (DATA / "scenario.json").write_text(json.dumps(scenario, indent=2), encoding="utf-8")
    for name, rows in topics.items():
        path = DATA / f"{name}.jsonl"
        with path.open("w", encoding="utf-8", newline="\n") as handle:
            for row in rows:
                handle.write(json.dumps(row, separators=(",", ":")) + "\n")
        print(f"wrote {path.relative_to(ROOT)} ({len(rows)} rows)")


def produce_kafka(topics: dict[str, list[dict]]) -> None:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP", "").strip()
    if not bootstrap:
        print("Kafka skipped. Set KAFKA_BOOTSTRAP to produce the jsonl topics.")
        return
    try:
        from confluent_kafka import Producer
    except ImportError:
        print("KAFKA_BOOTSTRAP is set but confluent-kafka is not installed.")
        print("pip install confluent-kafka")
        return

    conf = {"bootstrap.servers": bootstrap}
    key = os.environ.get("KAFKA_API_KEY", "").strip()
    secret = os.environ.get("KAFKA_API_SECRET", "").strip()
    if key:
        conf.update(
            {
                "security.protocol": "SASL_SSL",
                "sasl.mechanism": "PLAIN",
                "sasl.username": key,
                "sasl.password": secret,
            }
        )
    producer = Producer(conf)
    sent = 0
    for topic, rows in topics.items():
        if topic == "rca_findings":
            continue
        for row in rows:
            producer.produce(
                f"{topic}_raw",
                key=row["deploy_id"].encode(),
                value=json.dumps(row).encode(),
            )
            sent += 1
            if sent % 200 == 0:
                producer.poll(0)
    producer.flush(30)
    print(f"produced {sent} records to {bootstrap} (rca_findings is left to Flink)")


def main() -> None:
    scenario = build_scenario()
    topics = topic_records(scenario)
    write_files(scenario, topics)
    incident = scenario["anomaly_window"]
    print(
        f"payments anomaly opens at window {incident} "
        f"({scenario['window_seconds']}s windows, train size {scenario['train_min']})"
    )
    produce_kafka(topics)


if __name__ == "__main__":
    main()
