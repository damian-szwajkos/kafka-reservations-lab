package lab.reservations.kafka;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * KafkaAdmin (auto-configured by Spring Boot) creates these topics on startup if they don't exist.
 * Partitions are the unit of parallelism: a group can have at most one active consumer per partition.
 */
@Configuration
public class KafkaTopicsConfig {

    @Bean
    KafkaAdmin.NewTopics labTopics(@Value("${app.topics.partitions:3}") int partitions) {
        return new KafkaAdmin.NewTopics(
                TopicBuilder.name(Topics.RESERVATION_REQUESTED).partitions(partitions).replicas(1).build(),
                TopicBuilder.name(Topics.RESERVATION_STATUS).partitions(partitions).replicas(1).build(),
                // A DLT needs at least as many partitions: a failed record goes to the same partition number
                TopicBuilder.name(Topics.RESERVATION_REQUESTED_DLT).partitions(partitions).replicas(1).build(),
                TopicBuilder.name(Topics.RESERVATION_STATUS_DLT).partitions(partitions).replicas(1).build());
    }
}
