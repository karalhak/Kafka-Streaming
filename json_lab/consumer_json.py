# Write your json consumer code here

import json
from kafka import KafkaConsumer, KafkaProducer

RAW_TOPIC = "flights_json"
FILTERED_TOPIC = "flights_high_volume"
BOOTSTRAP_SERVERS = ["localhost:9092"]
GROUP_ID = "json-clean-group"


def safe_json_deserializer(raw_bytes):
    try:
        return json.loads(raw_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as err:
        return {"_malformed": True, "_error": str(err), "_raw": str(raw_bytes)}


def run_consumer(group_id=GROUP_ID, auto_offset_reset="earliest"):
    consumer = KafkaConsumer(
        RAW_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=True,
        value_deserializer=safe_json_deserializer,
    )

    derived_producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Listening on '{RAW_TOPIC}' (routing count >= 100 to '{FILTERED_TOPIC}')...")

    try:
        for message in consumer:
            event = message.value

            if not isinstance(event, dict) or event.get("_malformed"):
                print(f"[Consumer][MALFORMED] offset={message.offset} | {event}")
                continue

            origin = event.get("origin_country")
            dest = event.get("dest_country")
            count = event.get("flight_count")
            year = event.get("year", "unknown")

            if origin is None or dest is None or not isinstance(count, int):
                print(f"[Consumer][INVALID SCHEMA] offset={message.offset} | {event}")
                continue

            print(
                f"[Consumer] offset={message.offset} | "
                f"{origin} -> {dest} ({count} flights, year={year})"
            )

            if count >= 100:
                derived_producer.send(FILTERED_TOPIC, value=event)
                print(f"   ↳ Routed to '{FILTERED_TOPIC}'")

    except KeyboardInterrupt:
        print("\nStopping JSON consumer...")
    finally:
        derived_producer.flush()
        derived_producer.close()
        consumer.close()


if __name__ == "__main__":
    run_consumer()
