package lab.reservations.flow;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.core.NestedExceptionUtils;
import org.springframework.kafka.listener.RecordInterceptor;
import org.springframework.stereotype.Component;

/**
 * Wraps every @KafkaListener call. Spring Boot puts a single RecordInterceptor bean on its default
 * listener container factory, so all listeners report here without touching their code.
 */
@Component
public class FlowRecordInterceptor implements RecordInterceptor<Object, Object> {

    private final FlowEventLog flow;

    public FlowRecordInterceptor(FlowEventLog flow) {
        this.flow = flow;
    }

    @Override
    public ConsumerRecord<Object, Object> intercept(ConsumerRecord<Object, Object> record,
                                                    Consumer<Object, Object> consumer) {
        return record;
    }

    @Override
    public void success(ConsumerRecord<Object, Object> record, Consumer<Object, Object> consumer) {
        flow.consumed(record, consumer.groupMetadata().groupId());
    }

    @Override
    public void failure(ConsumerRecord<Object, Object> record, Exception exception,
                        Consumer<Object, Object> consumer) {
        var cause = NestedExceptionUtils.getMostSpecificCause(exception);
        flow.failed(record, consumer.groupMetadata().groupId(),
                cause.getClass().getSimpleName() + ": " + cause.getMessage());
    }
}
