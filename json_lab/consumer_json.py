import json
from kafka import KafkaConsumer

# expected field -> expected type(s)
SCHEMA = {"transaction_id": int, "user_id": int, "amount": (int, float), "timestamp": str}

consumer = KafkaConsumer(
    "transactions-json",
    bootstrap_servers="localhost:9092",
    group_id="group",
    auto_offset_reset="earliest",  # start from the beginning on the first run
)

for msg in consumer:
    # 1) parse: the raw value is bytes, and it might not be JSON at all
    try:
        event = json.loads(msg.value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        print(f"MALFORMED not JSON (offset {msg.offset}): {msg.value!r}")
        continue

    # 2) check: every field must be present with the right type
    bad = [f for f, t in SCHEMA.items() if not isinstance(event.get(f), t)]
    if bad:
        print(f"MALFORMED bad fields {bad} (offset {msg.offset}): {event}")
        continue

    # 3) extract fields by name
    print(f"tx {event['transaction_id']}: user {event['user_id']} paid {event['amount']} at {event['timestamp']}")