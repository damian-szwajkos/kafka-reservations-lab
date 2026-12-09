package lab.reservations.playground;

import java.time.LocalDate;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ThreadLocalRandom;

import lab.reservations.availability.AvailabilityProperties;
import lab.reservations.flow.FlowEventLog;
import lab.reservations.kafka.Topics;
import lab.reservations.reservation.Reservation;
import lab.reservations.reservation.ReservationService;
import org.apache.kafka.common.errors.GroupNotEmptyException;
import org.apache.kafka.common.errors.UnknownMemberIdException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

/** Knobs for experiments: load, failures, pausing/rewinding consumers, and a view into the broker. */
@RestController
@RequestMapping("/api/playground")
public class PlaygroundController {

    private static final List<String> GUESTS = List.of("Ada", "Linus", "Grace", "Ken", "Barbara", "Alan",
            "Margaret", "Dennis", "Frances", "Edsger", "Radia", "Bjarne");

    public record ListenerView(String id, String group, boolean running, boolean pauseRequested,
                               boolean paused, int concurrency) {
    }

    private final ReservationService reservations;
    private final KafkaInspector inspector;
    private final RawProducer raw;
    private final DeadLetterInspector deadLetters;
    private final KafkaListenerEndpointRegistry registry;
    private final FlowEventLog flow;
    private final List<String> resources;

    public PlaygroundController(ReservationService reservations, KafkaInspector inspector, RawProducer raw,
                                DeadLetterInspector deadLetters, KafkaListenerEndpointRegistry registry,
                                FlowEventLog flow, AvailabilityProperties availability) {
        this.reservations = reservations;
        this.inspector = inspector;
        this.raw = raw;
        this.deadLetters = deadLetters;
        this.registry = registry;
        this.flow = flow;
        this.resources = List.copyOf(availability.capacity().keySet());
    }

    /** Many reservations at once. Leave resourceId/date empty to spread them randomly. */
    @PostMapping("/burst")
    public List<Reservation> burst(@RequestParam(defaultValue = "20") int count,
                                   @RequestParam(required = false) String resourceId,
                                   @RequestParam(required = false) LocalDate date,
                                   @RequestParam(required = false) String guest) {
        var random = ThreadLocalRandom.current();
        var created = new ArrayList<Reservation>();
        for (int i = 0; i < Math.min(count, 1_000); i++) {
            String resource = resourceId != null ? resourceId : resources.get(random.nextInt(resources.size()));
            LocalDate day = date != null ? date : LocalDate.now().plusDays(random.nextInt(3));
            String who = guest != null ? guest + (count > 1 ? "-" + (i + 1) : "")
                    : GUESTS.get(random.nextInt(GUESTS.size()));
            created.add(reservations.request(resource, day, who));
        }
        return created;
    }

    /** Puts a record on reservation.requested that the JSON deserializer cannot read. */
    @PostMapping("/poison-pill")
    public Map<String, Object> poisonPill(@RequestParam(defaultValue = "this is not JSON {") String payload)
            throws Exception {
        var metadata = raw.send(Topics.RESERVATION_REQUESTED, "poison", payload);
        return Map.of("topic", metadata.topic(), "partition", metadata.partition(), "offset", metadata.offset());
    }

    @GetMapping("/topics")
    public List<KafkaInspector.TopicView> topics() throws Exception {
        return inspector.topics();
    }

    @GetMapping("/groups")
    public List<KafkaInspector.GroupView> groups() throws Exception {
        return inspector.groups();
    }

    @GetMapping("/dlt")
    public List<DeadLetterInspector.DeadLetter> deadLetters() {
        return DeadLetterInspector.newestFirst(deadLetters.all());
    }

    @GetMapping("/listeners")
    public List<ListenerView> listeners() {
        return KafkaInspector.GROUP_TOPICS.keySet().stream()
                .map(id -> view(id, container(id)))
                .toList();
    }

    /**
     * pause/resume: the consumer stays in the group (keeps its partitions) but stops fetching, so lag grows.
     * stop/start: the consumer leaves the group; its partitions are rebalanced to remaining members.
     * rewind: stop, move committed offsets back to the beginning, start again; the group re-reads everything.
     */
    @PostMapping("/listeners/{id}/{action}")
    public ListenerView control(@PathVariable String id, @PathVariable String action) throws Exception {
        var container = container(id);
        switch (action) {
            case "pause" -> container.pause();
            case "resume" -> container.resume();
            case "stop" -> container.stop();
            case "start" -> container.start();
            case "rewind" -> rewind(id, container);
            default -> throw new ResponseStatusException(HttpStatus.BAD_REQUEST,
                    "action must be pause, resume, stop, start or rewind");
        }
        flow.info(id, "listener " + action);
        return view(id, container);
    }

    private void rewind(String group, MessageListenerContainer container) throws Exception {
        container.stop();
        // The broker only accepts an offset reset for an empty group; leaving can take a moment to register.
        for (int attempt = 1; ; attempt++) {
            try {
                inspector.rewindToEarliest(group);
                break;
            } catch (ExecutionException e) {
                boolean notEmptyYet = e.getCause() instanceof GroupNotEmptyException
                        || e.getCause() instanceof UnknownMemberIdException;
                if (!notEmptyYet || attempt == 20) {
                    container.start();
                    throw e;
                }
                Thread.sleep(500);
            }
        }
        container.start();
    }

    private MessageListenerContainer container(String id) {
        var container = registry.getListenerContainer(id);
        if (container == null) {
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "no listener " + id);
        }
        return container;
    }

    private static ListenerView view(String id, MessageListenerContainer c) {
        int concurrency = c instanceof org.springframework.kafka.listener.ConcurrentMessageListenerContainer<?, ?> cc
                ? cc.getConcurrency() : 1;
        return new ListenerView(id, c.getGroupId(), c.isRunning(), c.isPauseRequested(), c.isContainerPaused(),
                concurrency);
    }

    @ExceptionHandler({ExecutionException.class, java.util.concurrent.TimeoutException.class})
    ResponseEntity<Map<String, String>> brokerUnavailable(Exception e) {
        var cause = e.getCause() != null ? e.getCause() : e;
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .body(Map.of("error", cause.getClass().getSimpleName() + ": " + cause.getMessage()));
    }
}
