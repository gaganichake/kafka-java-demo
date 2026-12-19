package demo.kafka.archival.service;

import com.fasterxml.jackson.databind.JsonNode;
import demo.kafka.archival.entity.ReservationEntity;
import demo.kafka.archival.exception.InvalidDataException;
import demo.kafka.archival.repository.ReservationRepository;
import demo.kafka.archival.util.Conversion;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Service;

// Archives a copy of every valid reservation message to the database.
//
// This service runs in its own consumer group (group-B), so it receives every message of the topic,
// independently of the reservation consumers (group-A).
//
// Error handling (see KafkaConsumerConfig.errorHandler):
// - Invalid messages (InvalidDataException, or a value that is not JSON) go straight to the dead letter topic.
// - Other failures (e.g. the database) are retried, then go to the dead letter topic.
// Either way the offset is committed afterwards, so one bad record does not block its partition.
//
// Duplicates: the reservationId is the primary key. A reservation that is already archived is skipped,
// so redelivered messages are idempotent without a shared cache. (Redis is deliberately not used:
// group-A already stores every reservationId there, so this service would see them all as duplicates.)
@Service
public class MessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(MessageConsumer.class);

    private final ReservationRepository reservationRepository;

    public MessageConsumer(ReservationRepository reservationRepository) {
        this.reservationRepository = reservationRepository;
    }

    @KafkaListener(containerFactory = "kafkaListenerContainerFactory",
            topics = "${spring.kafka.topic.name}")
    public void receiveMessage(ConsumerRecord<String, JsonNode> record, Acknowledgment acknowledgment) {
        JsonNode message = record.value();
        validate(message);

        int reservationId = message.get("reservationId").asInt();
        if (reservationRepository.existsById(reservationId)) {
            log.warn("Reservation #{} is already archived. Skipping offset {}-{}@{}.",
                    reservationId, record.topic(), record.partition(), record.offset());
            acknowledgment.acknowledge();
            return;
        }

        reservationRepository.save(new ReservationEntity(
                reservationId,
                message.get("eventId").asInt(),
                message.toString(),
                record.topic(),
                record.partition(),
                record.offset()));
        acknowledgment.acknowledge();
        log.info("Archived reservation #{} from {}-{}@{}",
                reservationId, record.topic(), record.partition(), record.offset());
    }

    private void validate(JsonNode message) throws InvalidDataException {
        if (!Conversion.validateSchema(message, log)) {
            throw new InvalidDataException("Invalid schema: " + message);
        }
        int eventId = message.get("eventId").asInt();
        if (eventId < 1) {
            throw new InvalidDataException("Invalid message eventId: " + eventId + ", must be positive.");
        }
        int reservationId = message.get("reservationId").asInt();
        if (reservationId < 1) {
            throw new InvalidDataException("Invalid message reservationId: " + reservationId + ", must be positive.");
        }
    }
}
