package lab.reservations.availability;

import java.util.List;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/availability")
public class AvailabilityController {

    public record SettingsChange(Long processingDelayMs, Boolean idempotent) {
    }

    private final AvailabilityService availability;

    public AvailabilityController(AvailabilityService availability) {
        this.availability = availability;
    }

    @GetMapping
    public List<AvailabilityService.ResourceView> resources() {
        return availability.snapshot();
    }

    @GetMapping("/settings")
    public AvailabilityService.Settings settings() {
        return availability.settings();
    }

    /** e.g. {"processingDelayMs": 500} to make the consumer slow, {"idempotent": false} for lab 6. */
    @PutMapping("/settings")
    public AvailabilityService.Settings update(@RequestBody SettingsChange change) {
        return availability.update(change.processingDelayMs(), change.idempotent());
    }

    @PostMapping("/reset")
    public void reset() {
        availability.reset();
    }
}
