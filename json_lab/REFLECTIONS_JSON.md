# JSON Lab – Reflections and Schema Decisions

## Reflection Questions

### Why is JSON better than CSV for streaming?
A CSV row has no field names, so the consumer has to know the column order. If a column is added, removed or moved, every value after it can shift and be read as the wrong field. JSON events carry their own field names (`{"amount": 19.99}`), so a consumer reads fields by name and ignores the ones it doesn't need. JSON also keeps types (number vs. text) and can be validated one event at a time. In the lab, adding `currency` and `schema_version` did not break the existing consumer, which would not have been safe with CSV.

### What problems does schema evolution introduce?
Producers and consumers are deployed separately, so they rarely change at the same moment.
- **Adding a field** is backward compatible: old consumers ignore it.
- **Removing or renaming a field** is a breaking change. In the lab, removing `timestamp` made the consumer reject every event, because it required that field.
- Old and new event shapes sit in the same topic at the same time, so consumers have to handle both versions.
- Without a schema registry, nothing stops a producer from publishing an incompatible event.

### Why is Kafka often used as a source of truth?
Kafka is an append-only log. Events are stored in order, are not changed or deleted after being read, and every consumer group can read them independently. This lets you replay the full history (new `group_id` + `auto_offset_reset="earliest"`), rebuild downstream data, find bad events by partition and offset, and fix mistakes by appending a corrected event instead of overwriting data. Other systems (databases, filtered topics, dashboards) can be derived from the log, and rebuilt from it if they go wrong.

## Explanation of Schema Decisions

- **Required fields:** `transaction_id` (int), `user_id` (int) and `amount` (int or float). The consumer cannot process an event without them, so it rejects the event if they are missing or have the wrong type.
- **Optional fields:** `timestamp` (str) and `currency` (str). They are type-checked only when present. If missing, the consumer uses defaults (`timestamp = "unknown"`, `currency = "EUR"`).
- **`schema_version`:** added in version 2 events so a consumer knows which shape it is reading. Events without it are treated as version 1.
- **Tolerant consumer:** it requires only what it truly needs and ignores unknown fields. This keeps it working when the producer adds fields.
- **Validation in the consumer:** parsing and checking happen inside `try/except` (not in a `value_deserializer`), so one bad message cannot crash the consumer. Bad events are printed as `MALFORMED` with their offset and skipped.
- **Producer validation:** `producer_json.py` skips CSV rows that cannot be parsed (bad numbers or dates) and logs them, so broken rows never reach the topic.
- **Fixing data:** bad events stay in the log. A corrected event is appended, and the latest valid event wins.
- **Derived topic (Task 5):** `router_json.py` reads `transactions-json` and writes events with `amount >= 100` to `transactions-filtered`. The raw topic stays untouched.