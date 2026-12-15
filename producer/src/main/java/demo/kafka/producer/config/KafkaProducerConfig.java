package demo.kafka.producer.config;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

@Configuration
public class KafkaProducerConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaProducerConfig.class);

    @Autowired
    public KafkaProperties kafkaProperties;

    private final String instanceId = generateInstanceId();

    @Bean
    public KafkaTemplate<String, JsonNode> kafkaTemplate(ProducerFactory<String, JsonNode> producerFactory) {
        log.info("Creating Kafka Template");
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    public ReservationAvroHttpMessageConverter reservationAvroHttpMessageConverter() {
        return new ReservationAvroHttpMessageConverter();
    }

    @Bean
    public ProducerFactory<String, JsonNode> producerFactory() {
        log.info("Creating Kafka Producer Factory");
        DefaultKafkaProducerFactory<String, JsonNode> factory =
                new DefaultKafkaProducerFactory<>(getProducerConfigs());
        factory.setTransactionIdPrefix("producer-tx-" + instanceId + "-");
        return factory;
    }

    public Map<String, Object> getProducerConfigs() {
        Map<String, Object> props = new HashMap<>(kafkaProperties.buildProducerProperties(null));
        log.info("Kafka Producer Configurations: {}", props);
        return props;
    }

    // Alternatively, use Kafka Client library directly
    // When using the raw producer bean, you must handle the manual initTransactions(),
    // beginTransaction(), commitTransaction(), and error handling block yourself:
    @Bean(name = "kafkaProducer")
    public KafkaProducer<String, JsonNode> createKafkaProducer() {
        log.info("Creating Kafka Producer");
        Map<String, Object> props = new HashMap<>(getProducerConfigs());
        props.put(ProducerConfig.TRANSACTIONAL_ID_CONFIG, "producer-tx-" + instanceId + "-0");
        return new KafkaProducer<>(props);
    }

    private String generateInstanceId() {
        String hostname = System.getenv("HOSTNAME");
        return (hostname == null || hostname.isBlank())
                ? UUID.randomUUID().toString()
                : hostname;
    }

}
