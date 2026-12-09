package lab.reservations.flow;

import java.util.List;

import org.springframework.http.MediaType;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@RestController
@RequestMapping("/api/flow")
public class FlowController {

    private final FlowEventLog flow;

    public FlowController(FlowEventLog flow) {
        this.flow = flow;
    }

    /** The latest events, oldest first. */
    @GetMapping
    public List<FlowEvent> recent(@RequestParam(defaultValue = "200") int limit) {
        return flow.recent(limit);
    }

    /** Live stream: {@code curl -N localhost:8080/api/flow/stream} */
    @GetMapping(path = "/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public SseEmitter stream() {
        return flow.subscribe();
    }
}
