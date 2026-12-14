import csv, json, sys

with open(sys.argv[1], newline="") as f:
    for row in csv.DictReader(f):   # each row becomes a dict keyed by header
        event = {
            "transaction_id": int(row["transaction_id"]),
            "user_id": int(row["user_id"]),
            "amount": float(row["amount"]),
            "timestamp": row["timestamp"].replace(" ", "T"),
        }
        print(json.dumps(event))    # one JSON object per line