package demo.kafka.producer;

import demo.kafka.producer.config.KafkaProducerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;

import java.util.Map;

class KafkaProducerConfigTest {

    @Test
    void producerFactoryUsesInstanceTransactionalIdPrefix() {
        KafkaProducerConfig config = new KafkaProducerConfig();
        config.kafkaProperties = new KafkaProperties();

        DefaultKafkaProducerFactory<?, ?> factory =
                (DefaultKafkaProducerFactory<?, ?>) config.producerFactory();

        Assertions.assertNotNull(factory.getTransactionIdPrefix());
        Assertions.assertTrue(factory.getTransactionIdPrefix().startsWith("producer-tx-"));
        Assertions.assertFalse(factory.getTransactionIdPrefix().contains("fixed-transaction"));
    }

    @Test
    void producerConfigsDoNotContainFixedTransactionalId() {
        KafkaProducerConfig config = new KafkaProducerConfig();
        config.kafkaProperties = new KafkaProperties();

        Map<String, Object> configs = config.getProducerConfigs();

        Assertions.assertFalse(configs.containsKey(ProducerConfig.TRANSACTIONAL_ID_CONFIG));
    }
}
