package lab.reservations.kafka;

import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;

import lab.reservations.flow.FlowProducerListener;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.FixedBackOff;

/**
 * What happens when a @KafkaListener throws:
 * <ol>
 *   <li>The error handler re-seeks the partition and the record is delivered again (2 retries, 1 s apart).</li>
 *   <li>If it still fails, DeadLetterPublishingRecoverer copies it to {@code <topic>.DLT} (same partition),
 *       with headers describing the exception, and the offset is committed so the partition moves on.</li>
 *   <li>Deserialization errors (poison pills) are not retried at all: retrying can't fix bad bytes.</li>
 * </ol>
 * Spring Boot picks up a single {@code CommonErrorHandler} bean and puts it on every listener container.
 */
@Configuration
public class KafkaErrorHandlingConfig {

    @Bean
    DefaultErrorHandler kafkaErrorHandler(DeadLetterProducer deadLetterProducer) {
        var recoverer = new DeadLetterPublishingRecoverer(deadLetterProducer.template(),
                (record, ex) -> new TopicPartition(record.topic() + Topics.DLT_SUFFIX, record.partition()));
        return new DefaultErrorHandler(recoverer, new FixedBackOff(1_000L, 2L));
    }

    /**
     * The DLT producer must write two kinds of values: objects that were deserialized fine but failed in the
     * listener (written back as JSON), and raw byte[] of poison pills that never became objects.
     * It is not a KafkaTemplate bean on purpose: declaring one would replace Spring Boot's default template.
     */
    @Bean
    DeadLetterProducer deadLetterProducer(ProducerFactory<Object, Object> producerFactory,
                                          FlowProducerListener flowListener) {
        return new DeadLetterProducer(producerFactory, flowListener);
    }

    public static final class DeadLetterProducer implements DisposableBean {

        private final DefaultKafkaProducerFactory<Object, Object> factory;
        private final KafkaTemplate<Object, Object> template;

        @SuppressWarnings({"unchecked", "rawtypes"})
        DeadLetterProducer(ProducerFactory<Object, Object> base, FlowProducerListener flowListener) {
            Map<String, Object> config = new HashMap<>(base.getConfigurationProperties());
            Map<Class<?>, Serializer<?>> byType = new LinkedHashMap<>();
            byType.put(byte[].class, new ByteArraySerializer());
            byType.put(Object.class, new JacksonJsonSerializer<>());
            this.factory = new DefaultKafkaProducerFactory<>(config,
                    (Serializer) new StringSerializer(), (Serializer) new DelegatingByTypeSerializer(byType, true));
            this.template = new KafkaTemplate<>(factory);
            this.template.setProducerListener(flowListener);
        }

        KafkaTemplate<Object, Object> template() {
            return template;
        }

        @Override
        public void destroy() {
            factory.destroy();
        }
    }
}
