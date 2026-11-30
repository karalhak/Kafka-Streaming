import json
import os
import time
from kafka import KafkaProducer

TOPIC_NAME = "flights_json_v2"
BOOTSTRAP_SERVERS = ["localhost:9092"]
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
JSON_FILE = os.path.join(BASE_DIR, "2015-summary.json")


def build_event(raw_line, line_num):
    record = json.loads(raw_line)
    origin = record.get("ORIGIN_COUNTRY_NAME")
    dest = record.get("DEST_COUNTRY_NAME")
    count = record.get("count")

    if not origin or not dest or count is None:
        raise ValueError(f"Missing required field(s) at line {line_num}")

    return {
        "schema_version": 2,
        "origin_country": str(origin).strip(),
        "dest_country": str(dest).strip(),
        "flight_count": int(count),
        "is_us_route": "United States" in (origin, dest),
    }


def run_producer(json_path=JSON_FILE, delay=0.1, max_rows=25):
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: v.encode("utf-8"),
    )

    print(f"Streaming v2 JSON + dirty test events to '{TOPIC_NAME}'...")

    with open(json_path, mode="r", encoding="utf-8") as f:
        for line_num, line in enumerate(f, start=1):
            if line_num > max_rows:
                break
            raw_line = line.strip()
            if not raw_line:
                continue

            event = build_event(raw_line, line_num)
            producer.send(TOPIC_NAME, value=json.dumps(event))
            print(f"[Producer][v2] Line {line_num} sent -> {event}")
            time.sleep(delay)

    dirty_samples = [
        '{"schema_version": 1, "origin_country": "France", "dest_country": "United States", "flight_count": 180, "year": 2015}',
        '{"schema_version": 2, "origin_country": "Germany", "flight_count": 90}',
        '{"schema_version": 2, "origin_country": "Spain", "dest_country": "Italy", "flight_count": -12}',
        '{broken-json-payload',
    ]
    for idx, bad_payload in enumerate(dirty_samples, start=1):
        producer.send(TOPIC_NAME, value=bad_payload)
        print(f"[Producer][Test Edge Case {idx}] sent -> {bad_payload}")
        time.sleep(delay)

    producer.flush()
    producer.close()
    print("Finished streaming Phase 2 JSON events.")


if __name__ == "__main__":
    run_producer()
