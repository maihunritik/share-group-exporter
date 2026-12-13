# share-group-exporter

Prometheus metrics for **Kafka share groups** (KIP-932, "Queues for Kafka").

Existing Kafka exporters compute lag from committed offsets. Share groups don't commit offsets,
so those tools don't see share groups at all. This exporter reads share-group state through the
Kafka Admin API and serves it on `/metrics`.

## Metrics

| Metric | Labels | Meaning |
|---|---|---|
| `kafka_share_group_scrape_success` | | 1 if the last read from Kafka worked |
| `kafka_share_group_members` | group | Consumers in the group (dead ones count until their session expires) |
| `kafka_share_group_state` | group, state | Current group state (Stable, Empty, ...) |
| `kafka_share_group_start_offset` | group, topic, partition | Everything before this offset is finished |
| `kafka_share_group_lag` | group, topic, partition | Records not yet finished (brokers 4.2+, KIP-1226) |

## Run it

Needs Java 17+ and Kafka 4.2+ (tested with 4.4.0).

1. Start Kafka: `docker compose up -d`, or run the Kafka 4.4.0 release directly (see below).
2. Build: `mvn package`
3. Start the exporter (defaults: `KAFKA_BOOTSTRAP=localhost:9092`, `PORT=9400`):
   ```
   java -cp target/share-group-exporter.jar dev.sharegroup.Exporter
   ```
4. Open http://localhost:9400/metrics

### Demo workload

```
java -cp target/share-group-exporter.jar dev.sharegroup.Demo setup          # topic "orders", group "email-workers"
java -cp target/share-group-exporter.jar dev.sharegroup.Demo produce 300
java -cp target/share-group-exporter.jar dev.sharegroup.Demo worker A 200 10      # 200 ms per message, reject every 10th
java -cp target/share-group-exporter.jar dev.sharegroup.Demo worker C 200 0 8     # dies after 8 messages, holding locks
```

### Kafka without Docker (Windows)

From the extracted `kafka_2.13-4.4.0` folder, set `log.dirs` in a copy of `config/server.properties`, then:

```
java -cp "libs/*" kafka.tools.StorageTool format --standalone -t <uuid from: kafka.tools.StorageTool random-uuid> -c config/local.properties
java -cp "libs/*" kafka.Kafka config/local.properties
```

Don't delete topics on native Windows: the broker can't rename the open log files and shuts down.
To start over, stop the broker, delete the data folder and format again.

## Grafana dashboard

![Dashboard showing partition 2 stuck after a worker crashed](docs/dashboard-stuck-partition.png)

With the exporter running:

1. Start Prometheus with the included config: `prometheus --config.file=monitoring/prometheus.yml`
2. In Grafana, add a Prometheus data source (default `http://localhost:9090`).
3. Dashboards > New > Import, then upload `monitoring/grafana-dashboard.json`.

It shows lag and start offset per partition, members, and a **Stuck partitions** table
(lag above 0 with no progress for 30 s). With long lock durations or slow records, raise that window.

## What the demo showed (Kafka 4.4.0)

1. **A crashed worker hides behind a healthy-looking group.** After worker C died, `members` still said 2
   for about 40 s and partitions 0 and 2 drained normally. Only partition 1's lag, frozen at 90, showed the problem.
   Per-partition lag is the signal; a group total would have hidden it.
2. **Locks can expire under a slow worker.** With the default `share.acquire.mode=batch_optimized`, a consumer
   is handed whole producer batches (300 records here) even with `max.poll.records=5`. At 200 ms each,
   most locks expired, messages were redelivered (delivery #2) and late acknowledgements failed.
   `record_limit` fixed it.
3. **Lag moves in steps.** The start offset only moves past a record batch once every record in it is finished,
   so lag can sit at its full value while work is actually happening.
4. **Partitions still matter.** A share group still hands partitions to members; it only shares one partition
   between members when there are more members than partitions. Unkeyed messages that land in one partition
   leave other workers idle.

## Next

- Alert rule for stuck partitions
- Testcontainers integration test that reproduces finding 1
- Client-side metrics for accepts, releases, rejects, redeliveries and failed acks (the broker doesn't expose these per group)
- Contribute share-group support upstream: themoah/klag#139, kafbat/kafka-ui#1138

## License

[Apache 2.0](LICENSE)
