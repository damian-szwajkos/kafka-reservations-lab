package lab.reservations.reservation;

import java.time.Instant;
import java.time.LocalDate;
import java.util.UUID;

import lab.reservations.events.ReservationDecided;
import lab.reservations.events.ReservationRequested;
import lab.reservations.kafka.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

/**
 * "reservation-service": owns reservations. It never decides availability itself; it asks by publishing
 * an event and later learns the answer from {@code reservation.status}.
 */
@Service
public class ReservationService {

    private static final Logger log = LoggerFactory.getLogger(ReservationService.class);

    private final ReservationRepository repository;
    private final KafkaTemplate<String, Object> kafka;

    public ReservationService(ReservationRepository repository, KafkaTemplate<String, Object> kafka) {
        this.repository = repository;
        this.kafka = kafka;
    }

    public Reservation request(String resourceId, LocalDate date, String guest) {
        var reservation = repository.save(
                Reservation.pending(UUID.randomUUID().toString(), resourceId, date, guest));

        var event = new ReservationRequested(reservation.id(), resourceId, date, guest, Instant.now());
        // Key = resourceId: every request for the same room hashes to the same partition, so one consumer
        // sees them in the order they were sent. That is what makes "first come, first served" possible.
        //
        // Note the dual write: we saved to the repository AND sent to Kafka, without a shared transaction.
        // If the app died between the two, the reservation would stay PENDING forever. In production you'd
        // use the transactional outbox pattern. Here it's left as an exercise (README, "Going further").
        kafka.send(Topics.RESERVATION_REQUESTED, resourceId, event);
        return reservation;
    }

    @KafkaListener(id = Topics.GROUP_RESERVATION, topics = Topics.RESERVATION_STATUS)
    void onDecision(ReservationDecided decision) {
        var status = switch (decision.decision()) {
            case CONFIRMED -> Reservation.Status.CONFIRMED;
            case REJECTED -> Reservation.Status.REJECTED;
        };
        repository.update(decision.reservationId(), current -> current.decided(status, decision.reason()))
                .ifPresentOrElse(
                        r -> log.info("reservation {} is now {}", r.id(), r.status()),
                        () -> log.info("decision for unknown reservation {} (app restarted?), ignored",
                                decision.reservationId()));
    }
}
