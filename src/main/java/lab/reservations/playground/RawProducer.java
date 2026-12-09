package lab.reservations.playground;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import lab.reservations.flow.FlowProducerListener;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.stereotype.Component;

/** Sends plain strings, bypassing the JSON serializer, so we can put a "poison pill" on a topic. */
@Component
public class RawProducer implements DisposableBean {

    private final DefaultKafkaProducerFactory<Object, Object> factory;
    private final KafkaTemplate<Object, Object> template;

    public RawProducer(ProducerFactory<Object, Object> base, FlowProducerListener flowListener) {
        Map<String, Object> config = new HashMap<>(base.getConfigurationProperties());
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        this.factory = new DefaultKafkaProducerFactory<>(config);
        this.template = new KafkaTemplate<>(factory);
        this.template.setProducerListener(flowListener);
    }

    public RecordMetadata send(String topic, String key, String value) throws Exception {
        return template.send(topic, key, value).get(5, TimeUnit.SECONDS).getRecordMetadata();
    }

    @Override
    public void destroy() {
        factory.destroy();
    }
}
