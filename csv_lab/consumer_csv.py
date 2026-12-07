import sys
from kafka import KafkaConsumer

group = sys.argv[1] if len(sys.argv) > 1 else "csv-test-group"
name = sys.argv[2] if len(sys.argv) > 2 else "c1"

consumer = KafkaConsumer(
    "transactions-csv",
    bootstrap_servers="localhost:9092",
    group_id=group,
    auto_offset_reset="earliest",
    enable_auto_commit=True,
)

last_seq = {}
try:
    for msg in consumer:
        headers = dict(msg.headers or [])
        seq = int(headers.get("seq", b"-1"))
        flag = ""
        if seq < last_seq.get(msg.partition, -1):
            flag = "  <-- OUT OF ORDER within partition!"
        last_seq[msg.partition] = seq
        print(f"[{name}|{group}] p={msg.partition} off={msg.offset} seq={seq} | {msg.value.decode('utf-8')}{flag}")
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
