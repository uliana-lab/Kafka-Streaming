import json
from kafka import KafkaConsumer

REQUIRED = {"transaction_id": int, "user_id": int, "amount": (int, float)}
OPTIONAL = {"timestamp": str, "currency": str}

consumer = KafkaConsumer(
    "transactions-json",
    bootstrap_servers="localhost:9092",
    group_id="replay-3",
    auto_offset_reset="earliest",
)

for msg in consumer:
    try:
        event = json.loads(msg.value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        print(f"MALFORMED not JSON (offset {msg.offset}): {msg.value!r}")
        continue

    bad = [f for f, t in REQUIRED.items() if not isinstance(event.get(f), t)]
    bad += [f for f, t in OPTIONAL.items() if f in event and not isinstance(event[f], t)]
    if bad:
        print(f"MALFORMED bad fields {bad} (offset {msg.offset}): {event}")
        continue

    version = event.get("schema_version", 1)
    ts = event.get("timestamp", "unknown")
    cur = event.get("currency", "EUR")
    print(f"tx {event['transaction_id']} (v{version}): user {event['user_id']} paid {event['amount']} {cur} at {ts}")