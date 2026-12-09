package lab.reservations.playground;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import lab.reservations.kafka.Topics;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

/**
 * Asks the broker what the kafka-topics.sh / kafka-consumer-groups.sh CLIs would show:
 * partitions with their offsets, and for every group its members, committed offsets and lag.
 */
@Component
public class KafkaInspector implements DisposableBean {

    /** Which topics each group reads. */
    public static final Map<String, List<String>> GROUP_TOPICS = new LinkedHashMap<>();

    static {
        GROUP_TOPICS.put(Topics.GROUP_AVAILABILITY, List.of(Topics.RESERVATION_REQUESTED));
        GROUP_TOPICS.put(Topics.GROUP_RESERVATION, List.of(Topics.RESERVATION_STATUS));
        GROUP_TOPICS.put(Topics.GROUP_NOTIFICATION, List.of(Topics.RESERVATION_STATUS));
        GROUP_TOPICS.put(Topics.GROUP_DLT_INSPECTOR,
                List.of(Topics.RESERVATION_REQUESTED_DLT, Topics.RESERVATION_STATUS_DLT));
    }

    public static final List<String> TOPICS = List.of(Topics.RESERVATION_REQUESTED, Topics.RESERVATION_STATUS,
            Topics.RESERVATION_REQUESTED_DLT, Topics.RESERVATION_STATUS_DLT);

    public record PartitionView(int partition, Integer leader, long earliestOffset, long endOffset) {
    }

    public record TopicView(String name, List<PartitionView> partitions) {
    }

    /** committed = next offset the group will read; lag = endOffset - committed. */
    public record GroupPartitionView(String topic, int partition, Long committed, long endOffset, long lag,
                                     String owner) {
    }

    public record GroupView(String group, String state, int members, long totalLag,
                            List<GroupPartitionView> partitions) {
    }

    private final Admin admin;

    public KafkaInspector(KafkaAdmin kafkaAdmin) {
        this.admin = Admin.create(kafkaAdmin.getConfigurationProperties());
    }

    public List<TopicView> topics() throws Exception {
        var descriptions = admin.describeTopics(TOPICS).allTopicNames().get(5, TimeUnit.SECONDS);
        var partitions = partitionsOf(TOPICS);
        var earliest = offsets(partitions, OffsetSpec.earliest());
        var latest = offsets(partitions, OffsetSpec.latest());

        var result = new ArrayList<TopicView>();
        for (String topic : TOPICS) {
            var views = descriptions.get(topic).partitions().stream()
                    .map(p -> {
                        var tp = new TopicPartition(topic, p.partition());
                        return new PartitionView(p.partition(), p.leader() == null ? null : p.leader().id(),
                                earliest.getOrDefault(tp, 0L), latest.getOrDefault(tp, 0L));
                    })
                    .toList();
            result.add(new TopicView(topic, views));
        }
        return result;
    }

    public List<GroupView> groups() throws Exception {
        var descriptions = admin.describeConsumerGroups(GROUP_TOPICS.keySet()).all().get(5, TimeUnit.SECONDS);
        var allPartitions = partitionsOf(TOPICS);
        var ends = offsets(allPartitions, OffsetSpec.latest());

        var result = new ArrayList<GroupView>();
        for (var entry : GROUP_TOPICS.entrySet()) {
            String group = entry.getKey();
            var description = descriptions.get(group);
            Map<TopicPartition, OffsetAndMetadata> committed = admin.listConsumerGroupOffsets(group)
                    .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);

            Map<TopicPartition, String> owners = new HashMap<>();
            description.members().forEach(m -> m.assignment().topicPartitions()
                    .forEach(tp -> owners.put(tp, m.clientId())));

            var views = new ArrayList<GroupPartitionView>();
            long totalLag = 0;
            for (var tp : allPartitions) {
                if (!entry.getValue().contains(tp.topic())) {
                    continue;
                }
                var offset = committed.get(tp);
                long end = ends.getOrDefault(tp, 0L);
                long lag = offset == null ? end : Math.max(0, end - offset.offset());
                totalLag += lag;
                views.add(new GroupPartitionView(tp.topic(), tp.partition(),
                        offset == null ? null : offset.offset(), end, lag, owners.get(tp)));
            }
            result.add(new GroupView(group, String.valueOf(description.groupState()),
                    description.members().size(), totalLag, views));
        }
        return result;
    }

    /** Moves a group's committed offsets back to the start of its topics. The group must have no members. */
    public void rewindToEarliest(String group) throws Exception {
        var partitions = partitionsOf(GROUP_TOPICS.get(group));
        var earliest = offsets(partitions, OffsetSpec.earliest());
        Map<TopicPartition, OffsetAndMetadata> target = earliest.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> new OffsetAndMetadata(e.getValue())));
        admin.alterConsumerGroupOffsets(group, target).all().get(5, TimeUnit.SECONDS);
    }

    private List<TopicPartition> partitionsOf(Collection<String> topics) throws Exception {
        var descriptions = admin.describeTopics(topics).allTopicNames().get(5, TimeUnit.SECONDS);
        var result = new ArrayList<TopicPartition>();
        for (String topic : topics) {
            descriptions.get(topic).partitions().forEach(p -> result.add(new TopicPartition(topic, p.partition())));
        }
        return result;
    }

    private Map<TopicPartition, Long> offsets(List<TopicPartition> partitions, OffsetSpec spec) throws Exception {
        Map<TopicPartition, OffsetSpec> request = new HashMap<>();
        partitions.forEach(tp -> request.put(tp, spec));
        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> info =
                admin.listOffsets(request).all().get(5, TimeUnit.SECONDS);
        Map<TopicPartition, Long> result = new HashMap<>();
        info.forEach((tp, i) -> result.put(tp, i.offset()));
        return result;
    }

    @Override
    public void destroy() {
        admin.close();
    }
}
