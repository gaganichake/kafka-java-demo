package demo.kafka.consumer.service;

import com.fasterxml.jackson.databind.JsonNode;
import demo.kafka.consumer.exception.InvalidDataException;
import demo.kafka.consumer.util.Conversion;
import io.github.resilience4j.retry.RetryRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JCircuitBreakerFactory;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;

// 1. Ordering Guarantees
// Kafka guarantees order strictly within a single partition. Because your producer is now assigning keys (eventId),
// messages (event reservations) with the same key (eventId) dynamically land on the same partition index.
//
// To preserve this sequential order safely during processing inside Spring Kafka:
// Concurrency Allocation:
// Set concurrency to match (or be less than) your topic's partition count.
// Spring creates separate isolated threads, assigning individual partitions exclusively to single threads.
//
// Single Thread per Partition:
// Avoid handing messages off to asynchronous thread pools (like @Async or an Executor) inside your listener.
// If thread B completes faster than thread A, you break order. Let the listener thread process synchronously.
//
// 2. Deduplication Logic
// Since Spring invokes your method sequentially per record, you can inspect the key right away using
// a distributed cache with a Time-To-Live (TTL) property to stop duplicates instantly.
// Redis is standard for this task.
//
// 3. Stream Joins
// Because @KafkaListener reads messages sequentially from a stream, it does not possess built-in state topology
// definitions like Kafka Streams to handle temporal window joins natively.
// Instead, you must build a stateful store manual join pattern:
//
// Co-Partitioning:
// Make sure both topics (e.g., reservations and payments) have the exact same number of partitions and use the exact same key (eventId) scheme.
//
// Same Consumer Group:
// Put both topics in the same @KafkaListener. Spring ensures that partition 0 of both topics maps to the exact same thread.
//
// State Storage:
// Write incoming events (reservation) into a cache or DB table, then query whether its matching pair (payment) has arrived yet.
//
// 4. Exactly-Once Production Configuration
// To complement your consumer logic and guarantee offset rollbacks don't pass duplicate writes further
// downstream, bind Spring Kafka's Transaction Manager to your listener container factory.
@Service
public class MessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(MessageConsumer.class);

    // Use for retrying downstream service calls
    @Autowired
    RetryRegistry retryRegistry;

    // Use for downstream service call to handle communication failures.
    @Autowired
    Resilience4JCircuitBreakerFactory circuitBreakerFactory;

    // Kafka Producer for sending messages to Dead Letter Queue
    @Autowired
    KafkaTemplate<String, JsonNode> kafkaTemplate;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Autowired
    private ReservationService reservationService;

    // Choice 1, use KafkaListener
    // To replay a message in Apache Kafka when processing fails, you have two main apporaches:
    // Option 1 - Do not acknowledge the message:
    // If you do not call acknowledgment.acknowledge(), the message offset is not committed.
    // Then Kafka will redeliver the nmessage after a rebalance or consumer restart.
    // Option 2 - Use a retry mechanism with a Dead Letter Quue (DLQ):
    // Retry processing the message a set number of times.
    // If it still fails, send it to a DLQ for later analysis and reprocessing.

    // We are using Option 2 here, with a retry mechanism and sent a Dead Letter Queue (DLQ) using circuitBreaker :
    // Upstream errors (InvalidDataException) - If the message is invalid, we send it to the DLQ, no retry.
    // Downstream errors (TimeoutException) - If the downstream service is unavailable, we retry a few times, and if it still fails, we send it to the DLQ.
    @KafkaListener(containerFactory = "kafkaListenerContainerFactory",
            topics = "${spring.kafka.topic.name}")
    public void receiveMessage(ConsumerRecord<String, JsonNode> record, Acknowledgment acknowledgment) {

        if (skipDuplicate(record)) {
            // Already processed: commit the offset so the duplicate is not redelivered and does not leave lag behind.
            acknowledgment.acknowledge();
            return;
        }

        // Applying Backpressure with Circuit Breaker for graceful failure handling of downstream service calls.
        // If the downstream service is unavailable, the circuit breaker will open and prevent further calls to the downstream service for a period of time.
        Boolean success = circuitBreakerFactory.create("downstreamServiceCircuitBreaker").run(() -> {
            processMessage(record, acknowledgment);
            return true;
        }, throwable -> {
            // Handle the failure case
            log.error("Message processing failed. Sending to DLQ - {}", record.value(), throwable);
            sendToDLQ(record, acknowledgment);
            return false;
        });

        log.info("Message processing completed? - {}, record - {}", success, record.value());
    }

    private void processMessage(ConsumerRecord<String, JsonNode> record, Acknowledgment acknowledgment) {
        validateUpstreamData(record);
        processAndJoin(record);
        callReservationService(record, acknowledgment);
    }
    private void callReservationService(ConsumerRecord<String, JsonNode> record, Acknowledgment acknowledgment) {
        log.info("Sending message to Reservation service: {}", record.value());
        JsonNode response = retryRegistry.retry("downstreamServiceRetry").executeSupplier(() -> {
            try {
                return reservationService.saveReservation(record.value());
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
        });

        log.info("Reservation service call was successful: {}, response: {}", record.value(), response);
        acknowledgment.acknowledge();
    }

    // Validate upstream data
    private void validateUpstreamData(ConsumerRecord<String, JsonNode> record) throws InvalidDataException {

        if(!Conversion.validateSchema(record.value(), log)){
            throw new InvalidDataException("Invalid schema: " + record.value());
        }

        // Now, validate field values
        JsonNode reservationId = record.value().get("reservationId");
        JsonNode eventId = record.value().get("eventId");

        if(eventId.asInt() < 1){
            throw new InvalidDataException("Invalid message eventId: "+ eventId.asInt() + ", must be positive.");
        }
        if(reservationId.asInt() < 1){
            throw new InvalidDataException("Invalid message reservationId: "+ reservationId.asInt() + ", must be positive.");
        }
        log.info("Upstream data validated successful: #{}", reservationId);
    }

    private void sendToDLQ(ConsumerRecord<String, JsonNode> record, Acknowledgment acknowledgment) {

        ProducerRecord<String, JsonNode> producerRecord = new ProducerRecord<>(
                "dlq-topic",
                record.key(),
                record.value());

        kafkaTemplate.executeInTransaction(kafkaOperations -> kafkaOperations.send(producerRecord)).whenComplete((result, exception) -> {
            RecordMetadata metadata = result.getRecordMetadata();
            if (exception != null) {
                log.error("Error sending message to topic {}: {}", metadata.topic(), exception.getMessage());
            } else {
                log.info("Message Successfully sent to DLQ - topic {}, partition {}, offset {}: {}",
                        metadata.topic(), metadata.partition(), metadata.offset(), producerRecord.value());
                acknowledgment.acknowledge();
            }
        });
    }

    private boolean skipDuplicate(ConsumerRecord<String, JsonNode> record) {
        JsonNode reservationId = record.value().get("reservationId");

        // Check and set an idempotency key atomically with a 24-hour expiration window
        Boolean isNewClaim = redisTemplate.opsForValue().setIfAbsent(
                reservationId.asText(), "duplicate reservation id", Duration.ofHours(24)
        );

        if (Boolean.FALSE.equals(isNewClaim)) {
            log.warn("Duplicate record detected for reservationId: {}. Dropping: {}.", reservationId, record.value());
            return true;
        }
        return false;
    }

    //TODO: Implement the processAndJoin method to handle stream joins between reservations and payments.
    private void processAndJoin(ConsumerRecord<String, JsonNode> record) {
        // Your core business logic goes here
//        String key = record.key();
//        JsonNode payload = record.value();

        // Both topics (reservations and payments) must have
        // equal number of partitions, same partition key, same consumer group id

//        if ("reservations".equals(record.topic())) {
//            // Save Reservation to your database state-store
//            reservationRepository.save(new reservationState(key, payload));
//
//            // Look up if matching Payment arrived early
//            PaymentState payment = paymentRepository.findById(key).orElse(null);
//            if (payment != null) {
//                executeJoinLogic(payload, payment.getPayload());
//            }
//        } else if ("payments".equals(record.topic())) {
//            // Save Payment to your database state-store
//            paymentRepository.save(new PaymentState(key, payload));
//
//            // Look up if matching Order arrived early
//            reservationState reservation = reservationRepository.findById(key).orElse(null);
//            if (reservation != null) {
//                executeJoinLogic(reservation.getPayload(), payload);
//            }
//        }
    }
}
