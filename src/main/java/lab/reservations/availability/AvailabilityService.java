package lab.reservations.availability;

import java.time.Instant;
import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

import lab.reservations.events.ReservationDecided;
import lab.reservations.events.ReservationDecided.Decision;
import lab.reservations.events.ReservationRequested;
import lab.reservations.flow.FlowEventLog;
import lab.reservations.kafka.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Service;

/**
 * "availability-service": consumes reservation requests, decides, and publishes the decision.
 *
 * <p>It runs {@code app.availability.concurrency} consumer threads. Kafka gives each thread its own
 * partitions, and because requests are keyed by resourceId, all requests for one room are handled by one
 * thread, in order. That is why the state below needs no locks per room.
 *
 * <p>Guest names trigger failure scenarios: a name containing {@code fail} always throws (ends in the DLT),
 * a name containing {@code flaky} throws twice and then succeeds on the third delivery.
 */
@Service
public class AvailabilityService {

    private static final Logger log = LoggerFactory.getLogger(AvailabilityService.class);

    public record Booking(String reservationId, String guest) {
    }

    public record ResourceView(String id, int capacity, Map<LocalDate, List<Booking>> bookings) {
    }

    public record Settings(long processingDelayMs, boolean idempotent) {
    }

    private final KafkaTemplate<String, Object> kafka;
    private final FlowEventLog flow;
    private final Map<String, Integer> capacity;

    private final Map<String, List<Booking>> bookings = new ConcurrentHashMap<>();
    private final Map<String, Decision> decided = new ConcurrentHashMap<>();
    private final Map<String, AtomicInteger> attempts = new ConcurrentHashMap<>();

    private volatile long processingDelayMs;
    private volatile boolean idempotent;

    public AvailabilityService(KafkaTemplate<String, Object> kafka, FlowEventLog flow, AvailabilityProperties props) {
        this.kafka = kafka;
        this.flow = flow;
        this.capacity = Map.copyOf(props.capacity());
        this.processingDelayMs = props.processingDelayMs();
        this.idempotent = props.idempotent();
    }

    @KafkaListener(id = Topics.GROUP_AVAILABILITY, topics = Topics.RESERVATION_REQUESTED,
            concurrency = "${app.availability.concurrency:3}")
    void onRequested(ReservationRequested request,
                     @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                     @Header(KafkaHeaders.OFFSET) long offset) {
        log.info("availability  p{}@{} {} [{}]", partition, offset, request.describe(), Thread.currentThread().getName());
        simulateWork();
        simulateFailures(request);

        if (idempotent && decided.containsKey(request.reservationId())) {
            flow.info(Topics.GROUP_AVAILABILITY, "skipped duplicate " + shortId(request.reservationId())
                    + " (already " + decided.get(request.reservationId()) + ")");
            return;
        }

        var decision = decide(request);
        // join(): wait for the broker's ack. If the send fails, the exception reaches the error handler and
        // this record is retried; the offset is only committed after this method returns normally.
        kafka.send(Topics.RESERVATION_STATUS, request.reservationId(), decision).join();

        if (decision.decision() == Decision.CONFIRMED) {
            bookings.computeIfAbsent(slot(request.resourceId(), request.date()), k -> new CopyOnWriteArrayList<>())
                    .add(new Booking(request.reservationId(), request.guest()));
        }
        decided.put(request.reservationId(), decision.decision());
    }

    private ReservationDecided decide(ReservationRequested request) {
        Integer max = capacity.get(request.resourceId());
        if (max == null) {
            return decision(request, Decision.REJECTED, "unknown resource");
        }
        int taken = bookings.getOrDefault(slot(request.resourceId(), request.date()), List.of()).size();
        if (taken >= max) {
            return decision(request, Decision.REJECTED, "fully booked (%d/%d)".formatted(taken, max));
        }
        return decision(request, Decision.CONFIRMED, "slot %d/%d".formatted(taken + 1, max));
    }

    private static ReservationDecided decision(ReservationRequested r, Decision decision, String reason) {
        return new ReservationDecided(r.reservationId(), r.resourceId(), r.date(), r.guest(), decision, reason,
                Instant.now());
    }

    private void simulateWork() {
        long delay = processingDelayMs;
        if (delay > 0) {
            try {
                Thread.sleep(delay);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }
    }

    private void simulateFailures(ReservationRequested request) {
        var guest = request.guest().toLowerCase(Locale.ROOT);
        if (guest.contains("fail")) {
            throw new IllegalStateException("simulated outage while checking " + request.resourceId());
        }
        if (guest.contains("flaky")) {
            int attempt = attempts.computeIfAbsent(request.reservationId(), id -> new AtomicInteger()).incrementAndGet();
            if (attempt < 3) {
                throw new IllegalStateException("flaky dependency, attempt " + attempt + " of 3");
            }
        }
    }

    // ---- read model and knobs for the playground ----

    public List<ResourceView> snapshot() {
        var result = new ArrayList<ResourceView>();
        new TreeMap<>(capacity).forEach((resource, max) -> {
            var byDate = new TreeMap<LocalDate, List<Booking>>();
            bookings.forEach((slot, list) -> {
                if (slot.startsWith(resource + "|")) {
                    byDate.put(LocalDate.parse(slot.substring(resource.length() + 1)), List.copyOf(list));
                }
            });
            result.add(new ResourceView(resource, max, byDate));
        });
        return result;
    }

    public Settings settings() {
        return new Settings(processingDelayMs, idempotent);
    }

    public Settings update(Long newDelayMs, Boolean newIdempotent) {
        if (newDelayMs != null) {
            processingDelayMs = Math.max(0, Math.min(newDelayMs, 10_000));
        }
        if (newIdempotent != null) {
            idempotent = newIdempotent;
        }
        flow.info(Topics.GROUP_AVAILABILITY, "settings: delay=" + processingDelayMs + "ms, idempotent=" + idempotent);
        return settings();
    }

    /** Forget all bookings and decisions (the topic is untouched). Useful before a replay. */
    public void reset() {
        bookings.clear();
        decided.clear();
        attempts.clear();
        flow.info(Topics.GROUP_AVAILABILITY, "in-memory state cleared");
    }

    private static String slot(String resourceId, LocalDate date) {
        return resourceId + "|" + date;
    }

    private static String shortId(String id) {
        return id.length() > 8 ? id.substring(0, 8) : id;
    }
}
