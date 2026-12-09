package lab.reservations.flow;

import java.time.Instant;

/**
 * One thing that happened to a record: it was written to a partition, a group processed it, or a group failed.
 * The flow view in the browser is built only from these.
 */
public record FlowEvent(
        long seq,
        Instant at,
        Kind kind,
        String topic,
        Integer partition,
        Long offset,
        String key,
        String group,
        String type,
        String summary) {

    public enum Kind { PRODUCED, CONSUMED, FAILED, INFO }
}
