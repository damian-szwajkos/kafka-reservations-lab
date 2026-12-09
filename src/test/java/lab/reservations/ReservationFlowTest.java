package lab.reservations;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.time.LocalDate;

import lab.reservations.kafka.Topics;
import lab.reservations.playground.DeadLetterInspector;
import lab.reservations.reservation.Reservation;
import lab.reservations.reservation.Reservation.Status;
import lab.reservations.reservation.ReservationRepository;
import lab.reservations.reservation.ReservationService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.context.EmbeddedKafka;

/**
 * Runs the whole flow against an in-memory Kafka broker (no Docker needed):
 * REST-level service → reservation.requested → availability-service → reservation.status → reservation-service.
 */
@SpringBootTest
@EmbeddedKafka(partitions = 3, bootstrapServersProperty = "spring.kafka.bootstrap-servers")
class ReservationFlowTest {

    @Autowired
    ReservationService service;

    @Autowired
    ReservationRepository repository;

    @Autowired
    DeadLetterInspector deadLetters;

    @Test
    void firstComeFirstServedPerRoom() {
        // room-b has capacity 1. Both requests share the key "room-b", so they land in the same partition
        // and are decided in order: the first wins, the second is rejected.
        var day = LocalDate.now().plusDays(10);
        var first = service.request("room-b", day, "Ada");
        var second = service.request("room-b", day, "Linus");

        assertThat(statusOf(first)).isEqualTo(Status.CONFIRMED);
        assertThat(statusOf(second)).isEqualTo(Status.REJECTED);
        assertThat(repository.findById(second.id()).orElseThrow().reason()).startsWith("fully booked");
    }

    @Test
    void flakyGuestSucceedsAfterRetries() {
        var reservation = service.request("desk-7", LocalDate.now().plusDays(11), "flaky Grace");
        assertThat(statusOf(reservation)).isEqualTo(Status.CONFIRMED);
    }

    @Test
    void failingGuestEndsUpInDeadLetterTopic() {
        var reservation = service.request("room-a", LocalDate.now().plusDays(12), "fail Ken");

        await().atMost(Duration.ofSeconds(20)).untilAsserted(() ->
                assertThat(deadLetters.all())
                        .anySatisfy(letter -> {
                            assertThat(letter.topic()).isEqualTo(Topics.RESERVATION_REQUESTED_DLT);
                            assertThat(letter.value()).contains(reservation.id());
                            assertThat(letter.message()).contains("simulated outage");
                        }));
        assertThat(repository.findById(reservation.id()).orElseThrow().status()).isEqualTo(Status.PENDING);
    }

    private Status statusOf(Reservation reservation) {
        return await().atMost(Duration.ofSeconds(20))
                .until(() -> repository.findById(reservation.id()).orElseThrow().status(), s -> s != Status.PENDING);
    }
}
