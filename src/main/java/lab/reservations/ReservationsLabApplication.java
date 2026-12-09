package lab.reservations;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

/**
 * One Spring Boot app that plays three services which only talk to each other through Kafka:
 *
 * <pre>
 *  REST API ──► reservation.requested ──► availability-service ──► reservation.status ──┬─► reservation-service
 *  (producer)     key = resourceId           (decides)               key = reservationId  └─► notification-service
 *                        │ failures after retries
 *                        └──► reservation.requested.DLT ──► dlt-inspector
 * </pre>
 *
 * Each "service" has its own consumer group, so Kafka treats them exactly like separate applications.
 */
@SpringBootApplication
@ConfigurationPropertiesScan
public class ReservationsLabApplication {

    public static void main(String[] args) {
        SpringApplication.run(ReservationsLabApplication.class, args);
    }
}
