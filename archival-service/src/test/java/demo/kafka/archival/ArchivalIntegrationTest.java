package demo.kafka.archival;

import com.fasterxml.jackson.databind.ObjectMapper;
import demo.kafka.archival.entity.ReservationEntity;
import demo.kafka.archival.repository.ReservationRepository;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

// Runs the whole service against an embedded Kafka broker and an in-memory H2 database.
@SpringBootTest(properties = {
        "spring.kafka.consumer.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.kafka.producer.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "spring.datasource.url=jdbc:h2:mem:archive-test",
        "server.port=0"
})
@EmbeddedKafka(partitions = 3, topics = {ArchivalIntegrationTest.TOPIC, ArchivalIntegrationTest.DLQ_TOPIC})
class ArchivalIntegrationTest {

    static final String TOPIC = "test-topic";
    static final String DLQ_TOPIC = "archival-dlq-topic";
    private static final String GROUP = "group-B";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Autowired
    private ReservationRepository repository;

    private static KafkaTemplate<String, String> producer;
    private static Consumer<String, String> dlqConsumer;

    @BeforeAll
    static void setUp(@Autowired EmbeddedKafkaBroker broker) {
        Map<String, Object> producerProps = KafkaTestUtils.producerProps(broker);
        producerProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producerProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        producer = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(producerProps));

        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps("dlq-reader", "false", broker);
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        dlqConsumer = new DefaultKafkaConsumerFactory<>(consumerProps,
                new StringDeserializer(), new StringDeserializer()).createConsumer();
        broker.consumeFromAnEmbeddedTopic(dlqConsumer, DLQ_TOPIC);
    }

    @AfterAll
    static void tearDown() {
        dlqConsumer.close();
        producer.destroy();
    }

    @Test
    void archivesValidMessageWithItsKafkaPosition() throws Exception {
        String message = reservation(1001, 40001);
        producer.send(TOPIC, "40001", message).get(10, TimeUnit.SECONDS);

        ReservationEntity archived = await(() -> repository.findById(1001));

        assertEquals(40001, archived.getEventId());
        assertEquals(MAPPER.readTree(message), MAPPER.readTree(archived.getReservationJson()));
        assertEquals(TOPIC, archived.getTopic());
        assertNotNull(archived.getOffset());
        assertNotNull(archived.getArchivedAt());
        awaitCommitted(archived.getPartition(), archived.getOffset() + 1);
    }

    @Test
    void skipsDuplicateAndCommitsItsOffset() throws Exception {
        producer.send(TOPIC, "40002", reservation(1002, 40002)).get(10, TimeUnit.SECONDS);
        ReservationEntity first = await(() -> repository.findById(1002));

        // Same reservation again, same key so same partition, but different content
        var duplicate = producer.send(TOPIC, "40002", reservation(1002, 40002).replace("John", "Jane"))
                .get(10, TimeUnit.SECONDS).getRecordMetadata();
        awaitCommitted(duplicate.partition(), duplicate.offset() + 1);

        ReservationEntity kept = repository.findById(1002).orElseThrow();
        assertEquals(first.getOffset(), kept.getOffset(), "the first copy is kept");
        assertTrue(kept.getReservationJson().contains("John"));
    }

    @Test
    void sendsInvalidSchemaToDeadLetterTopic() throws Exception {
        producer.send(TOPIC, "bad-schema", "{\"key\":\"value\"}").get(10, TimeUnit.SECONDS);
        assertDeadLettered("bad-schema", "{\"key\":\"value\"}");
    }

    @Test
    void sendsNegativeEventIdToDeadLetterTopic() throws Exception {
        String message = reservation(1003, -5);
        producer.send(TOPIC, "negative", message).get(10, TimeUnit.SECONDS);
        assertDeadLettered("negative", message);
        assertFalse(repository.existsById(1003));
    }

    @Test
    void sendsNonJsonValueToDeadLetterTopicWithoutBlockingThePartition() throws Exception {
        producer.send(TOPIC, "poison", "this is not json").get(10, TimeUnit.SECONDS);
        assertDeadLettered("poison", "this is not json");

        // Later messages are still archived
        producer.send(TOPIC, "poison", reservation(1004, 40004)).get(10, TimeUnit.SECONDS);
        await(() -> repository.findById(1004));
    }

    private void assertDeadLettered(String key, String value) {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            for (ConsumerRecord<String, String> record : KafkaTestUtils.getRecords(dlqConsumer, Duration.ofSeconds(1))) {
                if (key.equals(record.key())) {
                    assertEquals(value.replaceAll("\\s", ""), record.value().replaceAll("\\s", ""));
                    assertNotNull(record.headers().lastHeader("kafka_dlt-exception-fqcn"));
                    return;
                }
            }
        }
        fail("No record with key " + key + " on " + DLQ_TOPIC);
    }

    private void awaitCommitted(int partition, long expectedOffset) throws Exception {
        TopicPartition tp = new TopicPartition(TOPIC, partition);
        await(() -> {
            OffsetAndMetadata committed = KafkaTestUtils.getCurrentOffset(
                    broker.getBrokersAsString(), GROUP, TOPIC, partition);
            return Optional.ofNullable(committed)
                    .filter(offset -> offset.offset() >= expectedOffset)
                    .map(offset -> tp);
        });
    }

    private static <T> T await(CheckedSupplier<Optional<T>> check) throws Exception {
        long deadline = System.currentTimeMillis() + 20_000;
        while (System.currentTimeMillis() < deadline) {
            Optional<T> result = check.get();
            if (result.isPresent()) {
                return result.get();
            }
            Thread.sleep(200);
        }
        throw new AssertionError("Condition not met within 20s");
    }

    @FunctionalInterface
    private interface CheckedSupplier<T> {
        T get() throws Exception;
    }

    private static String reservation(int reservationId, int eventId) {
        return """
                {
                  "reservationId": %d,
                  "eventId": %d,
                  "name": {"firstName": "John", "lastName": "Doe"},
                  "address": {"line_1": "123 Main St", "city": "Anytown",
                              "stateCode": "CA", "zipCode": "12345", "countryCode": "USA"},
                  "email": "john.doe@example.com",
                  "phone": "+1234567890",
                  "sites": [{"site": "N90", "date": "2027-01-01", "startTime": 897908709, "endTime": 897908709}]
                }
                """.formatted(reservationId, eventId);
    }
}
