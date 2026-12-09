package lab.reservations.flow;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.support.ProducerListener;
import org.springframework.stereotype.Component;

/**
 * Called by KafkaTemplate after the broker acknowledges (or rejects) a send. RecordMetadata tells you
 * which partition the record landed in and at which offset. Spring Boot uses this bean instead of its
 * default LoggingProducerListener.
 */
@Component
public class FlowProducerListener implements ProducerListener<Object, Object> {

    private static final Logger log = LoggerFactory.getLogger(FlowProducerListener.class);

    private final FlowEventLog flow;

    public FlowProducerListener(FlowEventLog flow) {
        this.flow = flow;
    }

    @Override
    public void onSuccess(ProducerRecord<Object, Object> record, RecordMetadata metadata) {
        log.info("produced  {}-{}@{} key={}", metadata.topic(), metadata.partition(), metadata.offset(), record.key());
        flow.produced(metadata.topic(), metadata.partition(), metadata.offset(), record.key(), record.value());
    }

    @Override
    public void onError(ProducerRecord<Object, Object> record, RecordMetadata metadata, Exception exception) {
        log.warn("send to {} failed: {}", record.topic(), exception.getMessage());
        flow.info(null, "send to " + record.topic() + " failed: " + exception.getMessage());
    }
}
