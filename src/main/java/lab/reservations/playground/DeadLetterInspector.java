package lab.reservations.playground;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import lab.reservations.kafka.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.stereotype.Component;

/**
 * Reads the dead-letter topics as raw bytes (a poison pill isn't valid JSON, so we can't use the JSON
 * deserializer here) and keeps them for GET /api/playground/dlt. The recoverer added headers that explain
 * where each record came from and why it failed.
 */
@Component
public class DeadLetterInspector {

    public record DeadLetter(String topic, int partition, long offset, String key, String value,
                             String originalTopic, String originalPartition, String originalOffset,
                             String exception, String message, Instant receivedAt) {
    }

    private final List<DeadLetter> received = new ArrayList<>();

    @KafkaListener(id = Topics.GROUP_DLT_INSPECTOR,
            topics = {Topics.RESERVATION_REQUESTED_DLT, Topics.RESERVATION_STATUS_DLT},
            properties = {
                    "spring.deserializer.value.delegate.class=org.apache.kafka.common.serialization.ByteArrayDeserializer"
            })
    void onDeadLetter(ConsumerRecord<String, byte[]> record) {
        var letter = new DeadLetter(record.topic(), record.partition(), record.offset(), record.key(),
                record.value() == null ? null : new String(record.value(), StandardCharsets.UTF_8),
                header(record, KafkaHeaders.DLT_ORIGINAL_TOPIC),
                header(record, KafkaHeaders.DLT_ORIGINAL_PARTITION),
                header(record, KafkaHeaders.DLT_ORIGINAL_OFFSET),
                header(record, KafkaHeaders.DLT_EXCEPTION_FQCN),
                header(record, KafkaHeaders.DLT_EXCEPTION_MESSAGE),
                Instant.now());
        synchronized (received) {
            received.add(letter);
        }
    }

    public List<DeadLetter> all() {
        synchronized (received) {
            return List.copyOf(received);
        }
    }

    /** Partition and offset headers are binary ints/longs; text headers are UTF-8. */
    private static String header(ConsumerRecord<?, ?> record, String name) {
        Header header = record.headers().lastHeader(name);
        if (header == null) {
            return null;
        }
        byte[] v = header.value();
        if (name.equals(KafkaHeaders.DLT_ORIGINAL_PARTITION) && v.length == 4) {
            return String.valueOf(java.nio.ByteBuffer.wrap(v).getInt());
        }
        if (name.equals(KafkaHeaders.DLT_ORIGINAL_OFFSET) && v.length == 8) {
            return String.valueOf(java.nio.ByteBuffer.wrap(v).getLong());
        }
        return new String(v, StandardCharsets.UTF_8);
    }

    static List<DeadLetter> newestFirst(List<DeadLetter> letters) {
        var copy = new ArrayList<>(letters);
        java.util.Collections.reverse(copy);
        return copy;
    }
}
