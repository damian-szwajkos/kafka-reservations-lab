package lab.reservations.notification;

import lab.reservations.events.ReservationDecided;
import lab.reservations.kafka.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * "notification-service": a second consumer group on {@code reservation.status}.
 * Both groups get every message (publish/subscribe), and each keeps its own offsets, so pausing this one
 * does not slow down reservation-service at all.
 */
@Component
public class NotificationListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);

    @KafkaListener(id = Topics.GROUP_NOTIFICATION, topics = Topics.RESERVATION_STATUS)
    void onDecision(ReservationDecided decision) {
        log.info("[email to {}] your reservation of {} on {} is {}",
                decision.guest(), decision.resourceId(), decision.date(), decision.decision());
    }
}
