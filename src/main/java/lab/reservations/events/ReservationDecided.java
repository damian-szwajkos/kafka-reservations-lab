package lab.reservations.events;

import java.time.Instant;
import java.time.LocalDate;

/** Published by availability-service to {@code reservation.status}. */
public record ReservationDecided(
        String reservationId,
        String resourceId,
        LocalDate date,
        String guest,
        Decision decision,
        String reason,
        Instant decidedAt) implements LabEvent {

    public enum Decision { CONFIRMED, REJECTED }

    @Override
    public String describe() {
        return "%s → %s for %s on %s%s".formatted(guest, decision, resourceId, date,
                reason == null ? "" : " (" + reason + ")");
    }
}
