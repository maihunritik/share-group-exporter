package dev.sharegroup;

import org.apache.kafka.clients.admin.SharePartitionOffsetInfo;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.*;

class MetricsTest {

    @Test
    void rendersLagMembersAndState() {
        Map<TopicPartition, SharePartitionOffsetInfo> parts = new HashMap<>();
        parts.put(new TopicPartition("orders", 1), new SharePartitionOffsetInfo(40, Optional.empty(), Optional.of(7L)));
        parts.put(new TopicPartition("orders", 0), new SharePartitionOffsetInfo(10, Optional.empty(), Optional.empty()));
        parts.put(new TopicPartition("orders", 2), null); // no state yet

        String out = Metrics.render(List.of(new GroupSnapshot("email-workers", "Stable", 2, parts)), true);

        assertTrue(out.contains("kafka_share_group_scrape_success 1\n"));
        assertTrue(out.contains("kafka_share_group_members{group=\"email-workers\"} 2\n"));
        assertTrue(out.contains("kafka_share_group_state{group=\"email-workers\",state=\"Stable\"} 1\n"));
        assertTrue(out.contains("kafka_share_group_start_offset{group=\"email-workers\",topic=\"orders\",partition=\"0\"} 10\n"));
        assertTrue(out.contains("kafka_share_group_lag{group=\"email-workers\",topic=\"orders\",partition=\"1\"} 7\n"));
        // Missing lag (old broker) and missing state are skipped, not printed as 0.
        assertFalse(out.contains("kafka_share_group_lag{group=\"email-workers\",topic=\"orders\",partition=\"0\"}"));
        assertFalse(out.contains("partition=\"2\""));
        // Partitions come out in order.
        assertTrue(out.indexOf("partition=\"0\"} 10") < out.indexOf("partition=\"1\"} 40"));
    }

    @Test
    void failedScrapeStillRenders() {
        assertTrue(Metrics.render(List.of(), false).contains("kafka_share_group_scrape_success 0\n"));
    }

    @Test
    void escapesUserControlledNames() {
        assertEquals("a\\\"b\\\\c\\n", Metrics.esc("a\"b\\c\n"));
    }
}
