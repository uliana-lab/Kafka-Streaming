import json
from kafka import KafkaConsumer, KafkaProducer

# reads the raw topic; a new group + "earliest" means it processes ALL existing events
consumer = KafkaConsumer(
    "transactions-json",
    bootstrap_servers="localhost:9092",
    group_id="router-group",
    auto_offset_reset="earliest",
)
# writes to the derived topic
producer = KafkaProducer(bootstrap_servers="localhost:9092")

for msg in consumer:
    try:
        event = json.loads(msg.value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError):
        continue                                   # not JSON: drop it

    amount = event.get("amount")
    if isinstance(amount, (int, float)) and amount >= 100:   # the filter rule
        producer.send("transactions-filtered", msg.value)    # forward the original bytes
        print("-> filtered:", event)
    else:
        print("   skipped :", event)