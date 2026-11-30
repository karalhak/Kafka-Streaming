# Write your csv consumer code here

from kafka import KafkaConsumer

TOPIC_NAME = "transactions_csv"
BOOTSTRAP_SERVERS = ["localhost:9092"]
#GROUP_ID = "csv-clean-group"
GROUP_ID = "csv-replay-group"


def run_consumer(group_id=GROUP_ID, auto_offset_reset="earliest"):
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        auto_offset_reset=auto_offset_reset,
        enable_auto_commit=True,
        value_deserializer=lambda m: m.decode("utf-8"),
    )

    print(f"Listening on topic '{TOPIC_NAME}' (group_id='{group_id}')...")

    try:
        for message in consumer:
            print(
                f"[Consumer] partition={message.partition} | "
                f"offset={message.offset} | row={message.value}"
            )
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer.close()


if __name__ == "__main__":
    run_consumer()