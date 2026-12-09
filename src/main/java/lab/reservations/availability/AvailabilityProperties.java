package lab.reservations.availability;

import java.util.Map;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties("app.availability")
public record AvailabilityProperties(
        int concurrency,
        long processingDelayMs,
        boolean idempotent,
        Map<String, Integer> capacity) {
}
