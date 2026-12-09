package lab.reservations.reservation;

import java.net.URI;
import java.time.LocalDate;
import java.util.List;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/reservations")
public class ReservationController {

    public record CreateReservationRequest(@NotBlank String resourceId, @NotNull LocalDate date,
                                           @NotBlank String guest) {
    }

    private final ReservationService service;
    private final ReservationRepository repository;

    public ReservationController(ReservationService service, ReservationRepository repository) {
        this.service = service;
        this.repository = repository;
    }

    /**
     * 202 Accepted, not 201 Created: the request is stored as PENDING and the decision arrives
     * asynchronously. Poll GET /api/reservations/{id} to see it change.
     */
    @PostMapping
    public ResponseEntity<Reservation> create(@Valid @RequestBody CreateReservationRequest request) {
        var reservation = service.request(request.resourceId(), request.date(), request.guest());
        return ResponseEntity.accepted()
                .location(URI.create("/api/reservations/" + reservation.id()))
                .body(reservation);
    }

    @GetMapping
    public List<Reservation> list() {
        return repository.findAll();
    }

    @GetMapping("/{id}")
    public ResponseEntity<Reservation> get(@PathVariable String id) {
        return ResponseEntity.of(repository.findById(id));
    }
}
