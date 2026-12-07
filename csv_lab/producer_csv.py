import os, sys, time
from kafka import KafkaProducer

TOPIC = "transactions-csv"
DELAY = 0.2
USE_KEY = "--key" in sys.argv
DIRTY = "--dirty" in sys.argv

here = os.path.dirname(os.path.abspath(__file__))
path = os.path.join(here, "data", "transactions_dirty.csv" if DIRTY else "transactions.csv")

producer = KafkaProducer(bootstrap_servers="localhost:9092")

def on_success(meta):
    print(f"sent -> partition={meta.partition} offset={meta.offset}")

def on_error(exc):
    print("FAILED:", exc)

with open(path, encoding="utf-8") as f:
    next(f)
    for seq, line in enumerate(f):
        line = line.rstrip("\n")
        if not line.strip():
            continue
        key = line.split(",")[1].encode() if USE_KEY else None
        producer.send(TOPIC, value=line.encode("utf-8"), partition=0, key=key,
                      headers=[("seq", str(seq).encode())]).add_callback(on_success).add_errback(on_error)
        time.sleep(DELAY)

producer.flush()
