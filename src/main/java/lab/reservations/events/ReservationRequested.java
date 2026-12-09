package lab.reservations.events;

import java.time.Instant;
import java.time.LocalDate;

/** Published by the REST API to {@code reservation.requested}. It's a request, not yet a booking. */
public record ReservationRequested(
        String reservationId,
        String resourceId,
        LocalDate date,
        String guest,
        Instant requestedAt) implements LabEvent {

    @Override
    public String describe() {
        return "%s wants %s on %s".formatted(guest, resourceId, date);
    }
}
