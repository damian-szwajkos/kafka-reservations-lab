package lab.reservations.reservation;

import java.time.Instant;
import java.time.LocalDate;

public record Reservation(
        String id,
        String resourceId,
        LocalDate date,
        String guest,
        Status status,
        String reason,
        Instant createdAt,
        Instant updatedAt) {

    public enum Status { PENDING, CONFIRMED, REJECTED }

    static Reservation pending(String id, String resourceId, LocalDate date, String guest) {
        var now = Instant.now();
        return new Reservation(id, resourceId, date, guest, Status.PENDING, null, now, now);
    }

    Reservation decided(Status newStatus, String newReason) {
        return new Reservation(id, resourceId, date, guest, newStatus, newReason, createdAt, Instant.now());
    }
}
