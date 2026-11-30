#write your json producer code here

import json
import os
import time
from kafka import KafkaProducer

TOPIC_NAME = "flights_json"
BOOTSTRAP_SERVERS = ["localhost:9092"]
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
JSON_FILE = os.path.join(BASE_DIR, "2015-summary.json")


def parse_and_validate(raw_line, line_num):
    record = json.loads(raw_line)

    origin = record.get("ORIGIN_COUNTRY_NAME")
    dest = record.get("DEST_COUNTRY_NAME")
    count = record.get("count")

    if not origin or not dest or count is None:
        raise ValueError(f"Missing required field(s) at line {line_num}: {record}")

    return {
        "origin_country": str(origin).strip(),
        "dest_country": str(dest).strip(),
        "flight_count": int(count),
        "year": int(record.get("year", 2015)),
    }


def run_producer(json_path=JSON_FILE, delay=0.2):
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Streaming JSON events from {json_path} to topic '{TOPIC_NAME}'...")

    with open(json_path, mode="r", encoding="utf-8") as f:
        for line_num, line in enumerate(f, start=1):
            raw_line = line.strip()
            if not raw_line:
                continue

            try:
                event = parse_and_validate(raw_line, line_num)
            except (json.JSONDecodeError, ValueError, TypeError) as err:
                print(f"[Producer][SKIPPED MALFORMED] Line {line_num}: {err}")
                continue

            future = producer.send(TOPIC_NAME, value=event)
            meta = future.get(timeout=10)

            print(
                f"[Producer] Line {line_num} sent -> "
                f"partition={meta.partition}, offset={meta.offset} | {event}"
            )
            time.sleep(delay)

    producer.flush()
    producer.close()
    print("Finished streaming JSON events.")


if __name__ == "__main__":
    run_producer()