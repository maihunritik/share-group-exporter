package dev.sharegroup;

import org.apache.kafka.clients.admin.SharePartitionOffsetInfo;
import org.apache.kafka.common.TopicPartition;

import java.util.Comparator;
import java.util.List;
import java.util.Map;

/** Turns snapshots into the Prometheus text format. */
public final class Metrics {
    private Metrics() {}

    public static String render(List<GroupSnapshot> groups, boolean scrapeOk) {
        StringBuilder out = new StringBuilder();

        header(out, "kafka_share_group_scrape_success", "1 if the last read from Kafka worked, else 0.");
        out.append("kafka_share_group_scrape_success ").append(scrapeOk ? 1 : 0).append('\n');

        header(out, "kafka_share_group_members", "Consumers currently in the share group.");
        for (GroupSnapshot g : groups)
            out.append("kafka_share_group_members{group=\"").append(esc(g.group())).append("\"} ")
               .append(g.members()).append('\n');

        header(out, "kafka_share_group_state", "Group state; the series with value 1 is the current one.");
        for (GroupSnapshot g : groups)
            out.append("kafka_share_group_state{group=\"").append(esc(g.group()))
               .append("\",state=\"").append(esc(g.state())).append("\"} 1\n");

        header(out, "kafka_share_group_start_offset", "Share-partition start offset: everything before it is done.");
        forEachPartition(groups, (g, tp, info) ->
                line(out, "kafka_share_group_start_offset", g, tp, info.startOffset()));

        header(out, "kafka_share_group_lag", "Records not yet finished by the group (needs Kafka 4.2+ brokers).");
        forEachPartition(groups, (g, tp, info) ->
                info.lag().ifPresent(lag -> line(out, "kafka_share_group_lag", g, tp, lag)));

        return out.toString();
    }

    private interface PartitionVisitor { void visit(GroupSnapshot g, TopicPartition tp, SharePartitionOffsetInfo info); }

    private static void forEachPartition(List<GroupSnapshot> groups, PartitionVisitor v) {
        for (GroupSnapshot g : groups)
            g.partitions().entrySet().stream()
             .filter(e -> e.getValue() != null) // Kafka returns null for partitions it has no state for yet
             .sorted(Map.Entry.comparingByKey(Comparator.comparing(TopicPartition::topic)
                     .thenComparingInt(TopicPartition::partition)))
             .forEach(e -> v.visit(g, e.getKey(), e.getValue()));
    }

    private static void header(StringBuilder out, String name, String help) {
        out.append("# HELP ").append(name).append(' ').append(help).append('\n')
           .append("# TYPE ").append(name).append(" gauge\n");
    }

    private static void line(StringBuilder out, String name, GroupSnapshot g, TopicPartition tp, long value) {
        out.append(name).append("{group=\"").append(esc(g.group()))
           .append("\",topic=\"").append(esc(tp.topic()))
           .append("\",partition=\"").append(tp.partition()).append("\"} ")
           .append(value).append('\n');
    }

    // Group and topic names come from users, so escape them per the Prometheus text format.
    static String esc(String s) {
        return s.replace("\\", "\\\\").replace("\"", "\\\"").replace("\n", "\\n");
    }
}
