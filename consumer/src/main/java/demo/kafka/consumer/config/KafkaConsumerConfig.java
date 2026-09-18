package demo.kafka.consumer.config;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Configuration
public class KafkaConsumerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConsumerConfig.class);

    @Autowired
    public KafkaProperties kafkaProperties;

    // Option 1, use KafkaListener
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, JsonNode> kafkaListenerContainerFactory(ConsumerFactory<String, JsonNode> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, JsonNode> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setConcurrency(kafkaProperties.getListener().getConcurrency()); // You may override this in Listener annotation.
        factory.getContainerProperties().setAckMode(kafkaProperties.getListener().getAckMode());
        log.info("Kafka Listener Container Properties: {}", factory.getContainerProperties());
        return factory;
    }

    @Bean
    public ConsumerFactory<String, JsonNode> consumerFactory() {
        log.info("Creating Kafka Consumer Factory");
        return new DefaultKafkaConsumerFactory<>(getConsumerConfigs());
    }


    public Map<String, Object> getConsumerConfigs() {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildConsumerProperties(null));
        log.info("Kafka Consumer Configurations: {}", props);
        return props;
    }


    // Option 2, alternatively, use Kafka Consumer directly. Requires manual invocation.
    @Bean(name = "kafkaConsumer")
    public KafkaConsumer<String, JsonNode> createKafkaConsumer() {
        log.info("Creating Kafka Consumer");
        return new KafkaConsumer<>(getConsumerConfigs());
    }

    @Bean
    public KafkaTemplate<String, JsonNode> kafkaTemplate(ProducerFactory<String, JsonNode>  producerFactory) {
        log.info("Creating Kafka Template");
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public ProducerFactory<String, JsonNode> producerFactory() {
        log.info("Creating Kafka Producer Factory");
        DefaultKafkaProducerFactory<String, JsonNode> factory = new DefaultKafkaProducerFactory<>(getProducerConfigs());

        // When you configure transaction-id-prefix, Spring Kafka evaluates it and automatically appends
        // an incrementing numeric suffix (e.g., tx-id-0, tx-id-1) for every concurrent producer thread.
        // Set the prefix via the factory method
        factory.setTransactionIdPrefix("dlq-tx-" + generateContainerId() + "-");
        return factory;
    }

    public Map<String, Object> getProducerConfigs() {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildProducerProperties(null));
        log.info("Kafka Producer Configurations: {}", props);
        return props;
    }

    private String generateContainerId(){
        // Resolve container hostname or generate a UUID per container
        String containerId = System.getenv("HOSTNAME");
        if (containerId == null || containerId.isBlank()) {
            containerId = UUID.randomUUID().toString();
        }
        return containerId;
    }

}
