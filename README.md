# kafka-lab

Local 3-node Kafka cluster (KRaft, no ZooKeeper) to experiment with Kafka fundamentals: partitioning, consumer groups, offsets, retention and compaction.

## Stack

- `apache/kafka:4.4.0`, 3 nodes, each one `broker,controller` (combined mode, quorum of 3 voters).
- [Kafbat UI](https://github.com/kafbat/kafka-ui) `v1.5.1`.
- Listeners per node:

| Listener | Port | Used by |
|---|---|---|
| `INTERNAL` | 9092 | Containers on the Compose network (inter-broker replication, Kafbat, CLI via `docker compose exec`) |
| `EXTERNAL` | 19092 / 29092 / 39092 | Clients on the Docker host (`localhost:19092`, ...) |
| `CONTROLLER` | 9093 | KRaft quorum only |

Internal topics (`__consumer_offsets`, `__transaction_state`) and new topics default to replication factor 3.

## Run

1. Generate a cluster id (once):
   ```powershell
   "CLUSTER_ID=$(docker run --rm apache/kafka:4.4.0 /opt/kafka/bin/kafka-storage.sh random-uuid)" | Set-Content .env
   ```
2. Start the cluster:
   ```bash
   docker compose up -d --wait
   ```
3. Kafbat UI: http://localhost:8085
4. CLI shortcut used in the experiments below:
   ```bash
   k() { docker compose exec kafka-1 /opt/kafka/bin/"$@"; }
   ```

There are no volumes: `docker compose stop` keeps the data, `docker compose down` deletes it.

## Experiments

Topic `reservas`: 6 partitions, replication factor 3. Leaders ended up 2 per broker (p0/p4 on broker 1, p1/p5 on broker 2, p2/p3 on broker 3); the active KRaft controller was node 3.

### 1. Partitioning with and without key

```bash
k kafka-console-producer.sh --bootstrap-server kafka-1:9092 --topic reservas \
  --reader-property parse.key=true --reader-property key.separator=:
```

- **Expected:** without a key, messages spread across partitions; with a key, the same key always lands in the same partition.
- **Observed:**
  - 5 messages without key → **all in partition 4** (offsets 0–4).
  - With key: `sala-1` → always p2, `sala-2` → p4, `sala-3` → p0. Inside p2 the `sala-1` offsets grow in the order they were written.
  - `sala-2` shares p4 with the keyless messages; p1, p3 and p5 got nothing (3 keys, 6 partitions).
  - The console consumer printed `sala-3` before `sala-1` even though `sala-1` was written first: there is no order across partitions.
  - 20,000 keyless messages (`kafka-producer-perf-test.sh`) → 2,664 to 3,848 per partition: balanced, not exact.
- **Takeaway:** the sticky partitioner fills a batch for one partition before switching, so keyless traffic is only balanced at volume. Ordering is per partition only, so events that must stay ordered (same room) need the same key. Few or skewed keys leave partitions idle or overloaded (hot key).

### 2. Consumers in one group (1 → 3 → 7)

```bash
k kafka-console-consumer.sh --bootstrap-server kafka-1:9092 --topic reservas --group email
k kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --describe --group email [--members]
```

- **Expected:** 1 consumer gets 6 partitions, 3 consumers get 2 each, with 7 consumers one stays idle.
- **Observed:**
  - 1 consumer: all 6 partitions, lag 0 (new group starts at `latest`, so the 20,015 existing messages were skipped).
  - 3 consumers: 2 contiguous partitions each (RangeAssignor). The first consumer went from p0–p5 to p4–p5: members are sorted by id, not by arrival.
  - 7 consumers: 6 with 1 partition, 1 with 0 (the last id in alphabetical order).
- **Takeaway:** within a group a partition is read by at most one consumer, so the partition count caps parallelism. Every join/leave triggers a rebalance; with the classic eager protocol everyone revokes everything first.

### 3. Two groups on the same topic

- **Expected:** each group receives every message.
- **Observed:** each new message was printed once in group `email` (by the consumer owning its partition) and once in group `stats` (single consumer, all partitions). `--describe --all-groups` shows separate committed offsets per group.
- **Takeaway:** queue semantics inside a group, publish/subscribe across groups. Adding a new consumer service does not affect the others.

### 4. Lag

- **Expected:** with `stats` stopped, its lag grows by the number of produced messages; `email` stays at 0. On restart, `stats` resumes from its committed offsets.
- **Observed:** after 1,000 messages, `stats` showed "no active members" and lag 296 + 296 + 296 + 112 = **1,000** (keyless batches only hit 4 partitions). `email` lag 0. A new `stats` consumer (different consumer id) read the 1,000 messages and went back to lag 0; `auto.offset.reset=latest` was not applied.
- **Takeaway:** committed offsets belong to the group, not to the consumer instance, and survive restarts (kept 7 days without members by default). `auto.offset.reset` only applies when the group has no committed offset. Lag is the first metric to monitor.

### 5. Offset reset

```bash
k kafka-consumer-groups.sh --bootstrap-server kafka-1:9092 --group stats --topic reservas \
  --reset-offsets --shift-by -5 --execute   # or --to-earliest, --to-offset, --to-datetime, --dry-run
```

- **Expected:** the reset is refused while the group is active; once stopped, the group re-reads the shifted messages.
- **Observed:** refused while the consumer was running (group must be inactive). With the group stopped, every partition moved back exactly 5 (e.g. p0 4148 → 4143), and the restarted consumer re-read 30 messages. `email` was unaffected.
- **Takeaway:** reprocessing is just moving the committed offset, because reading never deletes. Stop the consumers first, otherwise their next commit overwrites the reset.

### 6. Retention (1 minute)

```bash
k kafka-topics.sh --bootstrap-server kafka-1:9092 --create --topic temporal --partitions 1 \
  --config retention.ms=60000 --config segment.ms=10000
k kafka-get-offsets.sh --bootstrap-server kafka-1:9092 --topic temporal --time -2   # -2 earliest, -1 latest
```

- **Expected:** after retention passes, old messages are deleted: the earliest offset moves forward, the latest does not.
- **Observed:** 101 messages. Earliest/latest went from 0/101 to **101/101** after ~6 minutes: the topic was empty, and the next message will get offset 101.
- **Takeaway:** messages are deleted by age whether or not anyone read them, and offsets are never reused. Deletion works on whole closed segments and is checked every 5 minutes, so it is not exact. A consumer that is down longer than the retention silently loses messages (its offset is out of range and `auto.offset.reset` kicks in).

### 7. Compaction

```bash
k kafka-topics.sh --bootstrap-server kafka-1:9092 --create --topic salas-estado --partitions 1 \
  --config cleanup.policy=compact --config segment.ms=10000 --config min.cleanable.dirty.ratio=0.01
```

- **Expected:** only the last value per key survives.
- **Observed:** 9 messages (`sala1` ×5, `sala2` ×3, `sala-9` ×1) → 3 left: offset 4 `sala1 ocupada`, offset 7 `sala2 mantenimiento`, offset 8 `sala-9 libre`. Original offsets kept, with gaps.
- **Takeaway:** a compacted topic is a "current state per key" table (catalogs, configuration, caches rebuilt on startup), while retention keeps a time-limited history of events. Compaction runs in the background and never touches the active segment, so consumers must upsert and tolerate several values per key and missing offsets. A `null` value (tombstone) deletes a key.
