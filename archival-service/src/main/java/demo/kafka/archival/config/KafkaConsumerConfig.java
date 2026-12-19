package demo.kafka.archival.config;

import com.fasterxml.jackson.databind.JsonNode;
import demo.kafka.archival.exception.InvalidDataException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.util.backoff.FixedBackOff;

import java.util.LinkedHashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    private final KafkaProperties kafkaProperties;

    public KafkaConsumerConfig(KafkaProperties kafkaProperties) {
        this.kafkaProperties = kafkaProperties;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, JsonNode> kafkaListenerContainerFactory(
            ConsumerFactory<String, JsonNode> consumerFactory, DefaultErrorHandler errorHandler) {
        ConcurrentKafkaListenerContainerFactory<String, JsonNode> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler);
        factory.setConcurrency(kafkaProperties.getListener().getConcurrency());
        factory.getContainerProperties().setAckMode(kafkaProperties.getListener().getAckMode());
        log.info("Kafka Listener Container Properties: {}", factory.getContainerProperties());
        return factory;
    }

    @Bean
    public ConsumerFactory<String, JsonNode> consumerFactory() {
        return new DefaultKafkaConsumerFactory<>(kafkaProperties.buildConsumerProperties(null));
    }

    // Invalid messages are not retried. Anything else is retried twice, 1s apart.
    // Then the record goes to the dead letter topic and its offset is committed.
    @Bean
    public DefaultErrorHandler errorHandler(@Value("${archival.dlq-topic}") String dlqTopic) {
        // Records that could not be deserialized keep their raw bytes, so they need a byte[] serializer.
        Map<Class<?>, KafkaOperations<?, ?>> templates = new LinkedHashMap<>();
        templates.put(byte[].class, new KafkaTemplate<>(producerFactory(new ByteArraySerializer())));
        templates.put(Object.class, new KafkaTemplate<>(producerFactory(null)));

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(templates,
                (record, exception) -> new TopicPartition(dlqTopic, -1)); // -1: let Kafka pick the partition
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(recoverer, new FixedBackOff(1000L, 2));
        errorHandler.addNotRetryableExceptions(InvalidDataException.class, DeserializationException.class);
        return errorHandler;
    }

    private <V> ProducerFactory<String, V> producerFactory(Serializer<V> valueSerializer) {
        DefaultKafkaProducerFactory<String, V> factory =
                new DefaultKafkaProducerFactory<>(kafkaProperties.buildProducerProperties(null));
        if (valueSerializer != null) {
            factory.setValueSerializer(valueSerializer);
        }
        return factory;
    }
}
