package lab.reservations.flow;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;

import lab.reservations.events.LabEvent;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

/** Keeps the latest flow events in memory and pushes new ones to browsers over Server-Sent Events. */
@Component
public class FlowEventLog {

    private static final int MAX_EVENTS = 1_000;

    private final AtomicLong seq = new AtomicLong();
    private final Deque<FlowEvent> recent = new ArrayDeque<>();
    private final List<SseEmitter> emitters = new CopyOnWriteArrayList<>();

    public void produced(String topic, int partition, long offset, Object key, Object value) {
        publish(FlowEvent.Kind.PRODUCED, topic, partition, offset, key, null, value, describe(value));
    }

    public void consumed(ConsumerRecord<?, ?> record, String group) {
        publish(FlowEvent.Kind.CONSUMED, record.topic(), record.partition(), record.offset(), record.key(),
                group, record.value(), describe(record.value()));
    }

    public void failed(ConsumerRecord<?, ?> record, String group, String error) {
        publish(FlowEvent.Kind.FAILED, record.topic(), record.partition(), record.offset(), record.key(),
                group, record.value(), error);
    }

    public void info(String group, String message) {
        publish(FlowEvent.Kind.INFO, null, null, null, null, group, null, message);
    }

    public List<FlowEvent> recent(int limit) {
        synchronized (recent) {
            var all = new ArrayList<>(recent);
            return all.subList(Math.max(0, all.size() - limit), all.size());
        }
    }

    public SseEmitter subscribe() {
        var emitter = new SseEmitter(0L); // never time out
        emitters.add(emitter);
        emitter.onCompletion(() -> emitters.remove(emitter));
        emitter.onTimeout(() -> emitters.remove(emitter));
        emitter.onError(e -> emitters.remove(emitter));
        return emitter;
    }

    private void publish(FlowEvent.Kind kind, String topic, Integer partition, Long offset, Object key,
                         String group, Object value, String summary) {
        var event = new FlowEvent(seq.incrementAndGet(), Instant.now(), kind, topic, partition, offset,
                key == null ? null : String.valueOf(key), group,
                value == null ? null : value.getClass().getSimpleName(), summary);
        synchronized (recent) {
            recent.addLast(event);
            while (recent.size() > MAX_EVENTS) {
                recent.removeFirst();
            }
        }
        for (var emitter : emitters) {
            try {
                emitter.send(SseEmitter.event().name("flow").data(event));
            } catch (IOException | IllegalStateException e) {
                emitters.remove(emitter);
            }
        }
    }

    private static String describe(Object value) {
        String text = switch (value) {
            case null -> "null (tombstone or failed deserialization)";
            case LabEvent event -> event.describe();
            case byte[] bytes -> "raw bytes: " + new String(bytes, StandardCharsets.UTF_8);
            default -> value.toString();
        };
        return text.length() > 160 ? text.substring(0, 157) + "..." : text;
    }
}
