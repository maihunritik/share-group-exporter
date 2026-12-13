package dev.sharegroup;

import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.AcknowledgeType;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaShareConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;

/**
 * A workload to break on purpose.
 *   setup                                   create topic "orders" and configure group "email-workers"
 *   produce <count>                         add messages
 *   worker <name> <msPerMsg> [rejectEvery] [crashAfter]
 *                                           process messages slowly; reject every Nth; die after N without acking
 */
public class Demo {
    static final String BOOTSTRAP = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");
    static final String TOPIC = "orders";
    static final String GROUP = "email-workers";

    public static void main(String[] args) throws Exception {
        if (args.length == 0) {
            System.out.println("usage: setup | produce <count> | worker <name> <msPerMsg> [rejectEvery] [crashAfter]");
            return;
        }
        switch (args[0]) {
            case "setup" -> setup();
            case "produce" -> produce(Integer.parseInt(args[1]));
            case "worker" -> worker(args[1], Long.parseLong(args[2]),
                    args.length > 3 ? Integer.parseInt(args[3]) : 0,
                    args.length > 4 ? Integer.parseInt(args[4]) : 0);
            default -> System.out.println("unknown command: " + args[0]);
        }
    }

    static void setup() throws Exception {
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", BOOTSTRAP))) {
            try {
                admin.createTopics(List.of(new NewTopic(TOPIC, 3, (short) 1))).all().get();
                System.out.println("created topic " + TOPIC + " with 3 partitions");
            } catch (ExecutionException e) {
                if (!(e.getCause() instanceof TopicExistsException)) throw e;
                System.out.println("topic " + TOPIC + " already exists");
            }
            // Share groups start at the latest message by default; earliest lets the demo see older messages.
            // 15 s is the broker's smallest allowed lock, so a crashed worker's messages come back quickly.
            admin.incrementalAlterConfigs(Map.of(new ConfigResource(ConfigResource.Type.GROUP, GROUP), List.of(
                    new AlterConfigOp(new ConfigEntry("share.auto.offset.reset", "earliest"), AlterConfigOp.OpType.SET),
                    new AlterConfigOp(new ConfigEntry("share.record.lock.duration.ms", "15000"), AlterConfigOp.OpType.SET)
            ))).all().get();
            System.out.println("configured group " + GROUP + ": start at earliest, 15 s lock");
        }
    }

    static void produce(int count) {
        try (var producer = new KafkaProducer<>(Map.<String, Object>of("bootstrap.servers", BOOTSTRAP),
                new StringSerializer(), new StringSerializer())) {
            long base = System.currentTimeMillis();
            // Round-robin by hand: without keys the producer puts a whole batch on one partition.
            for (int i = 0; i < count; i++) producer.send(new ProducerRecord<>(TOPIC, i % 3, null, "order-" + (base + i)));
        }
        System.out.println("produced " + count + " messages to " + TOPIC);
    }

    static void worker(String name, long msPerMsg, int rejectEvery, int crashAfter) throws InterruptedException {
        Map<String, Object> cfg = Map.of(
                "bootstrap.servers", BOOTSTRAP,
                "group.id", GROUP,
                "client.id", name,
                "share.acknowledgement.mode", "explicit",
                // The default (batch_optimized) locks whole producer batches, often far more than
                // max.poll.records; slow workers then outlive the lock and messages get redelivered.
                "share.acquire.mode", System.getenv().getOrDefault("ACQUIRE_MODE", "record_limit"),
                "max.poll.records", 5);
        try (var consumer = new KafkaShareConsumer<>(cfg, new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(TOPIC));
            int handled = 0;
            while (true) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofSeconds(1))) {
                    if (crashAfter > 0 && handled >= crashAfter) {
                        // Die holding locked messages: Kafka redelivers them once the lock expires.
                        System.out.println(name + " CRASHING with messages still locked");
                        Runtime.getRuntime().halt(1);
                    }
                    Thread.sleep(msPerMsg);
                    handled++;
                    boolean reject = rejectEvery > 0 && handled % rejectEvery == 0;
                    consumer.acknowledge(r, reject ? AcknowledgeType.REJECT : AcknowledgeType.ACCEPT);
                    System.out.printf("%s %s p%d@%d (delivery #%s)%n", name, reject ? "REJECT" : "ACCEPT",
                            r.partition(), r.offset(), r.deliveryCount().map(String::valueOf).orElse("?"));
                }
                // Acks for messages whose lock already expired fail here, not in acknowledge().
                consumer.commitSync().forEach((tp, err) -> err.ifPresent(e ->
                        System.out.println(name + " ACK FAILED " + tp + ": " + e.getMessage())));
            }
        }
    }
}
