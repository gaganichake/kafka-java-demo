package demo.kafka.producer.service;

import com.fasterxml.jackson.databind.JsonNode;
import jakarta.annotation.PostConstruct;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.concurrent.Future;

@Service
public class MessageProducer {

    private static final Logger log = LoggerFactory.getLogger(MessageProducer.class);

    @Autowired
    KafkaTemplate<String, JsonNode> kafkaTemplate;

    @Autowired
    KafkaProducer<String, JsonNode> kafkaProducer;

    @PostConstruct
    public void init() {
        kafkaProducer.initTransactions(); // requires a live Kafka broker; if you start the app without Kafka, startup will fail.
    }

    // For Ordering & Stream Joins:
    // The key dictates which partition the message lands on. To join two streams or guarantee order, related messages
    // (e.g., an order and its shipment update) must have the same key so they land on the exact same partition.
    // Common choices include an orderId, userId, or deviceId

    // Ordering: Messages with the same key will consistently route to the exact same partition, preserving the exact order you sent them in.
    // Stream Joins: Frameworks like Kafka Streams can now co-partition data based on this key to join matching records instantly.
    // Deduplication: If you need the consumer to filter out exact duplicates, use a unique identifier (like an eventId or idempotencyKey). The consumer can keep a short-lived cache of keys like Redis to immediately drop identical records.

    // Use KafkaTemplate to send messages to Kafka
    public void sendWithTemplate(JsonNode jsonNode, String topic) {

        // All messages (event reservations) belonging to the same Event ID will be delivered to the same Kafka partition
        // and Kafka guarantees order strictly within a single partition.
        ProducerRecord<String, JsonNode> record = new ProducerRecord<>(topic, jsonNode.get("eventId").asText(), jsonNode);

        kafkaTemplate.executeInTransaction(kafkaOperations -> kafkaOperations.send(record)).whenComplete((result, exception) -> {
            RecordMetadata metadata = result.getRecordMetadata();
            if (exception != null) {
                log.error("Error sending message to topic {}: {}", metadata.topic(), exception.getMessage());
            } else {
                log.info("Message sent to topic {}, partition {}, offset {}: {}",
                        metadata.topic(), metadata.partition(), metadata.offset(), record.value());
            }
        });
    }

    // Alternatively, use Kafka Client library directly
    // A standard KafkaProducer can only run one transaction at a time. If your containers handle concurrent
    // requests (e.g., via a web thread pool), multiple threads calling .beginTransaction() on the exact same
    // producer bean will throw an IllegalStateException or cause fencing.
    public void sendWithMessageProducer(JsonNode jsonNode, String topic) {
        try {
        kafkaProducer.beginTransaction();
        // All messages (event reservations) belonging to the same eventId will be delivered to the same Kafka partition
        // and Kafka guarantees order strictly within a single partition.
        ProducerRecord<String, JsonNode> record = new ProducerRecord<>(topic, jsonNode.get("eventId").asText(),jsonNode);
        Future<RecordMetadata> recordMetadata = kafkaProducer.send(record, (metadata, exception) -> {
            if (exception != null) {
                log.error("Error sending message to topic {}: {}", metadata.topic(), exception.getMessage());
            } else {
                log.info("Message sent to topic {}, partition {}, offset {}: {}",
                        metadata.topic(), metadata.partition(), metadata.offset(), record.value());
            }
        });
        // Commit the consumer offsets within the producer transaction
        kafkaProducer.commitTransaction();
// Learn this later

//            TopicPartition topicPartition = new TopicPartition(recordMetadata.get().topic(), recordMetadata.get().partition());
//            OffsetAndMetadata offsetAndMetadata = new OffsetAndMetadata(recordMetadata.get().offset() + 1);
//            Map<TopicPartition, OffsetAndMetadata> offsets = Map.of(topicPartition, offsetAndMetadata);
//            ConsumerGroupMetadata consumerGroupMetadata = new ConsumerGroupMetadata(KafkaProducerConfig.CONSUMER_GROUP_ID);
//            kafkaProducer.sendOffsetsToTransaction(offsets, consumerGroupMetadata);
        } catch (RuntimeException e) {
            kafkaProducer.abortTransaction();
        }
    }
}
