package lab.reservations.reservation;

import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.UnaryOperator;

import org.springframework.stereotype.Repository;

/**
 * In-memory on purpose: the lab is about Kafka, not JPA. Restarting the app wipes this state while Kafka
 * keeps every message, which is itself a good experiment (see the README, lab 7).
 */
@Repository
public class ReservationRepository {

    private final Map<String, Reservation> byId = new ConcurrentHashMap<>();

    public Reservation save(Reservation reservation) {
        byId.put(reservation.id(), reservation);
        return reservation;
    }

    public Optional<Reservation> findById(String id) {
        return Optional.ofNullable(byId.get(id));
    }

    public Optional<Reservation> update(String id, UnaryOperator<Reservation> change) {
        return Optional.ofNullable(byId.computeIfPresent(id, (key, current) -> change.apply(current)));
    }

    public List<Reservation> findAll() {
        return byId.values().stream()
                .sorted(Comparator.comparing(Reservation::createdAt).reversed())
                .toList();
    }
}
