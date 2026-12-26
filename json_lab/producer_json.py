import csv, json, sys
from kafka import KafkaProducer

from datetime import datetime

def parse_row(row):
    # strptime fails if the timestamp isn't exactly "YYYY-MM-DD HH:MM:SS"
    ts = datetime.strptime(row["timestamp"], "%Y-%m-%d %H:%M:%S")
    return {
        "transaction_id": int(row["transaction_id"]),
        "user_id": int(row["user_id"]),
        "amount": float(row["amount"]),
       # "timestamp": #ts.isoformat(),
        "currency": "EUR",     # new field
        "schema_version": 2,   # new: tells consumers which shape this is
    }

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    # turns each dict into JSON bytes automatically on send()
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

sent = 0
sent, skipped = 0, 0
with open(sys.argv[1], newline="") as f:
    for line, row in enumerate(csv.DictReader(f), start=2):
        try:
            event = parse_row(row)
        except (ValueError, TypeError) as e:
            skipped += 1
            print(f"skip line {line}: {e}")  # log it, don't crash
            continue
        producer.send("transactions-json", event)
        sent += 1

producer.flush()
print(f"sent {sent}, skipped {skipped}")