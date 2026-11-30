import json
from kafka import KafkaConsumer, KafkaProducer

RAW_TOPIC = "flights_json_v2"
FILTERED_TOPIC = "flights_high_volume"
DLQ_TOPIC = "flights_json_dlq"
BOOTSTRAP_SERVERS = ["localhost:9092"]
GROUP_ID = "json-v2-group"


def run_consumer(group_id=GROUP_ID, auto_offset_reset="earliest"):
    consumer = KafkaConsumer(
        RAW_TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=True,
        value_deserializer=lambda m: m.decode("utf-8", errors="replace"),
    )

    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Listening on '{RAW_TOPIC}' (high-volume -> '{FILTERED_TOPIC}', bad -> '{DLQ_TOPIC}')...")

    try:
        for message in consumer:
            raw_str = message.value
            try:
                event = json.loads(raw_str)
                if not isinstance(event, dict):
                    raise ValueError("Payload is not a JSON object")

                origin = event.get("origin_country")
                dest = event.get("dest_country")
                count = event.get("flight_count")
                version = event.get("schema_version", 1)
                is_us = event.get("is_us_route", "United States" in (str(origin), str(dest)))

                if not origin or not dest or not isinstance(count, int) or count < 0:
                    raise ValueError(f"Schema/value validation failed: {event}")

                print(
                    f"[Consumer][VALID v{version}] offset={message.offset} | "
                    f"{origin} -> {dest} ({count} flights, us_route={is_us})"
                )

                if count >= 100:
                    producer.send(FILTERED_TOPIC, value=event)
                    print(f"   ↳ Routed to '{FILTERED_TOPIC}'")

            except (json.JSONDecodeError, ValueError) as err:
                dlq_event = {"offset": message.offset, "error": str(err), "raw": raw_str}
                producer.send(DLQ_TOPIC, value=dlq_event)
                print(f"[Consumer][DLQ] {dlq_event}")

    except KeyboardInterrupt:
        print("\nStopping Phase 2 JSON consumer...")
    finally:
        producer.flush()
        producer.close()
        consumer.close()


if __name__ == "__main__":
    run_consumer()
