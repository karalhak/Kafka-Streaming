import os
import time
from kafka import KafkaProducer

TOPIC_NAME = "transactions_csv_dirty"
BOOTSTRAP_SERVERS = ["localhost:9092"]
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
CSV_FILE = os.path.join(BASE_DIR, "data", "transactions_dirty.csv")


def run_producer(csv_path=CSV_FILE, delay=0.3):
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: v.encode("utf-8"),
    )

    print(f"Streaming dirty rows from {csv_path} to topic '{TOPIC_NAME}'...")

    with open(csv_path, mode="r", encoding="utf-8") as f:
        header = f.readline().strip()
        print(f"Skipped CSV header: {header}")

        for row_num, line in enumerate(f, start=1):
            raw_row = line.strip()
            if not raw_row:
                continue

            future = producer.send(TOPIC_NAME, value=raw_row)
            meta = future.get(timeout=10)

            print(
                f"[Producer] Row {row_num} sent -> "
                f"partition={meta.partition}, offset={meta.offset} | {raw_row}"
            )
            time.sleep(delay)

    producer.flush()
    producer.close()
    print("Finished streaming dirty CSV rows.")


if __name__ == "__main__":
    run_producer()
