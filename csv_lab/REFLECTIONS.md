# CSV Lab – Observations (Tasks 1–7)

## Task 1 – Kafka Setup

Kafka runs in Docker in a container called `kafka`. The CLI tools live in `/opt/kafka/bin`, so I run them with `docker exec -it kafka /opt/kafka/bin/<tool>.sh --bootstrap-server localhost:9092 ...`. The Python scripts connect from outside the container on `localhost:9092`.

## Task 2 – Topic Design

Topic `transactions-csv`, 3 partitions. The name says what's in it and in what format. 3 partitions let up to 3 consumers in one group read in parallel and are enough to show ordering effects in Task 7, which wouldn't be visible with 1 partition. Partitions can be increased later, but not decreased.

## Task 3 – CSV Producer

`producer_csv.py` reads `data/transactions.csv` (columns `transaction_id,user_id,amount,timestamp`), skips the header and blank lines, and sends **one row = one message** as raw UTF-8 bytes. `time.sleep(DELAY)` with `DELAY = 0.2` streams ~5 rows/s instead of all at once.

- Each message gets a `seq` header (the row number), so the consumer can check order.
- `--key` uses the 2nd column (`user_id`) as the message key, so all rows of one user go to the same partition. Without it the key is `None` and rows get spread over partitions.
- `--dirty` switches to `transactions_dirty.csv` for Phase 2.
- `send()` is async, so success/error callbacks print the partition and offset of each message, or the error.
- `producer.flush()` at the end makes sure everything buffered is actually sent before the script exits.

## Task 4 – CSV Consumer

`consumer_csv.py` subscribes to `transactions-csv` and prints each raw row with its partition, offset and `seq`, e.g. `[c1|csv-group] p=0 off=12 seq=37 | ...`. The group and consumer name come from the command line (`python csv_lab/consumer_csv.py <group> <name>`). It keeps the last `seq` seen per partition and flags `OUT OF ORDER within partition!` if it ever goes backwards.

## Task 5 – Offsets & Replay

Consumer config: `group_id=group` (picked at launch via `sys.argv[1]`, default `csv-group`), `auto_offset_reset="earliest"`, `enable_auto_commit=True`. Producer sends ~1 msg every 0.2 s (`DELAY = 0.2`). Consumer prints `p` (partition), `off` (offset in that partition) and `seq` (original CSV row).

Restarting the consumer with `csv-group` printed nothing. The group had already committed offsets at the end of the topic, so it resumed there and had no new messages to read. `earliest` only kicks in when a group has no committed offset. With a new group (`new-group`) it replayed everything from the beginning.

So offsets are tracked per group, and replaying a topic is just a matter of using a new group.

## Task 6 – Consumer Groups

2 consumers in `group-A`, topic `transactions-csv` with 3 partitions. Consumer 1 got partitions 0 and 1, consumer 2 got partition 2. I checked this with `/opt/kafka/bin/kafka-consumer-groups.sh --describe --group group-A`, and lag was 0. Consumer 2 printed nothing at first, but that wasn't because it had no partition: the producer had already finished, so there was nothing new for it to read.

Then I increased the topic to 4 partitions (`kafka-topics.sh --alter --topic transactions-csv --partitions 4`) and started 3 consumers. Nothing printed at first because I had used the wrong group name (`transaction-group`, while my group ID was `csv-group`). In a fresh group (`python csv_lab/consumer_csv.py test-parallel-group`), two consumers printed and the third didn't, and `--describe` showed only 2 of the 3 had partitions.

Each partition goes to exactly one consumer in a group, and the split is redone (a rebalance) when consumers join or leave. After a finished rebalance, 4 partitions over 3 consumers is normally 2/1/1, so the third one most likely hadn't finished joining when I checked. Consumers beyond the number of partitions always sit idle.

## Task 7 – Ordering

Kafka guarantees order within a partition, not across partitions.

- All messages sent to `partition=0`, with `.get(timeout=10)` waiting for each send: rows arrived in CSV order.
- Multiple partitions, no key: rows from different partitions came in mixed together, so the overall order broke. Within each partition, the order still held.

To keep related events in order, send them to the same partition (e.g. same key).

## Reflection Questions

**Why doesn't Kafka care about CSV structure?** Kafka just stores and moves bytes. A message is a key/value byte array, and the producer and consumer decide what it means. Parsing the CSV is the application's job.

**What problems does CSV cause in streaming?** There's no schema or types, so everything arrives as a string. Fields are matched by position, so adding or reordering a column silently breaks consumers. Commas or quotes inside values, missing fields and bad rows only show up at read time (exactly what `transactions_dirty.csv` is for).

**Why are offsets critical?** They record how far each group has read. That lets a consumer resume after a restart without losing or re-reading data, lets different groups read the same topic independently, and makes replay possible (Task 5).
