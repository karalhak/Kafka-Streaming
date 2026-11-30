from datetime import datetime
from kafka import KafkaConsumer, KafkaProducer

RAW_TOPIC = "transactions_csv_dirty"
DLQ_TOPIC = "transactions_csv_dlq"
BOOTSTRAP_SERVERS = ["localhost:9092"]
GROUP_ID = "csv-dirty-group"


def parse_timestamp(ts_str):
    for fmt in ("%Y-%m-%d %H:%M:%S", "%Y/%m/%d %H:%M:%S"):
        try:
            return datetime.strptime(ts_str, fmt).strftime("%Y-%m-%d %H:%M:%S")
        except ValueError:
            continue
    raise ValueError(f"Invalid timestamp: '{ts_str}'")


def validate_csv_row(raw_row):
    parts = [p.strip() for p in raw_row.split(",")]
    if len(parts) != 4:
        raise ValueError(f"Expected 4 columns, got {len(parts)}")

    tx_id_str, user_id_str, amount_str, ts_str = parts

    if not tx_id_str or not user_id_str or not amount_str or not ts_str:
        raise ValueError("Missing required field(s)")

    tx_id = int(tx_id_str)
    user_id = int(user_id_str)
    amount = float(amount_str)
    if amount <= 0:
        raise ValueError(f"Non-positive amount: {amount}")

    clean_ts = parse_timestamp(ts_str)
    return {
        "transaction_id": tx_id,
        "user_id": user_id,
        "amount": amount,
        "timestamp": clean_ts,
    }


def run_consumer(group_id=GROUP_ID, auto_offset_reset="earliest"):
    consumer = KafkaConsumer(
        RAW_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=True,
        value_deserializer=lambda m: m.decode("utf-8"),
    )

    dlq_producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: v.encode("utf-8"),
    )

    seen_ids = set()
    total_valid_amount = 0.0

    print(f"Listening on '{RAW_TOPIC}' (bad/duplicate rows -> '{DLQ_TOPIC}')...")

    try:
        for message in consumer:
            raw_row = message.value
            try:
                clean = validate_csv_row(raw_row)

                if clean["transaction_id"] in seen_ids:
                    raise ValueError(f"Duplicate transaction_id={clean['transaction_id']}")

                seen_ids.add(clean["transaction_id"])
                total_valid_amount += clean["amount"]

                print(
                    f"[Consumer][VALID] offset={message.offset} | {clean} | "
                    f"Running Total=${total_valid_amount:.2f}"
                )

            except ValueError as err:
                dlq_payload = f"offset={message.offset} | reason={err} | raw={raw_row}"
                dlq_producer.send(DLQ_TOPIC, value=dlq_payload)
                print(f"[Consumer][DLQ] {dlq_payload}")

    except KeyboardInterrupt:
        print("\nStopping dirty CSV consumer...")
    finally:
        dlq_producer.flush()
        dlq_producer.close()
        consumer.close()


if __name__ == "__main__":
    run_consumer()
