package dev.sharegroup;

import org.apache.kafka.clients.admin.SharePartitionOffsetInfo;
import org.apache.kafka.common.TopicPartition;

import java.util.Map;

/** What we know about one share group at scrape time. */
public record GroupSnapshot(String group, String state, int members,
                            Map<TopicPartition, SharePartitionOffsetInfo> partitions) {
}
