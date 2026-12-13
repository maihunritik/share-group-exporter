package dev.sharegroup;

import com.sun.net.httpserver.HttpServer;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.GroupListing;
import org.apache.kafka.clients.admin.ListGroupsOptions;
import org.apache.kafka.clients.admin.ListShareGroupOffsetsSpec;
import org.apache.kafka.clients.admin.ShareGroupDescription;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicReference;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

/** Serves Kafka share-group state as Prometheus metrics on /metrics. */
public class Exporter {

    public static void main(String[] args) throws Exception {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP", "localhost:9092");
        int port = Integer.parseInt(System.getenv().getOrDefault("PORT", "9400"));

        Map<String, Object> adminConfig = Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);
        AtomicReference<Admin> admin = new AtomicReference<>(Admin.create(adminConfig));
        HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);
        server.createContext("/metrics", exchange -> {
            String body;
            try {
                body = Metrics.render(collect(admin.get()), true);
            } catch (Exception e) {
                // Report the failure as a metric so Prometheus can alert on it.
                System.err.println("scrape failed: " + e);
                body = Metrics.render(List.of(), false);
                // A client can get stuck after the cluster is rebuilt; start fresh for the next scrape.
                admin.getAndSet(Admin.create(adminConfig)).close(Duration.ofSeconds(1));
            }
            byte[] bytes = body.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "text/plain; version=0.0.4; charset=utf-8");
            exchange.sendResponseHeaders(200, bytes.length);
            exchange.getResponseBody().write(bytes);
            exchange.close();
        });
        server.start();
        System.out.println("Share-group exporter on http://localhost:" + port + "/metrics, Kafka at " + bootstrap);
    }

    // shortcut: queries Kafka on every scrape, fine for one Prometheus; cache it if many scrapers hit this.
    static List<GroupSnapshot> collect(Admin admin) throws Exception {
        List<String> groups = admin.listGroups(ListGroupsOptions.forShareGroups()).all().get(10, TimeUnit.SECONDS)
                .stream().map(GroupListing::groupId).toList();
        if (groups.isEmpty()) return List.of();

        Map<String, ShareGroupDescription> descriptions =
                admin.describeShareGroups(groups).all().get(10, TimeUnit.SECONDS);
        // An empty spec asks for every partition the group has state for.
        var offsets = admin.listShareGroupOffsets(groups.stream()
                        .collect(Collectors.toMap(Function.identity(), g -> new ListShareGroupOffsetsSpec())))
                .all().get(10, TimeUnit.SECONDS);

        List<GroupSnapshot> result = new ArrayList<>();
        for (String group : groups) {
            ShareGroupDescription d = descriptions.get(group);
            result.add(new GroupSnapshot(group,
                    d == null ? "Unknown" : d.groupState().toString(),
                    d == null ? 0 : d.members().size(),
                    offsets.getOrDefault(group, Map.of())));
        }
        return result;
    }
}
