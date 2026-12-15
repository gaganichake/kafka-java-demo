package demo.kafka.producer.controller;

import com.fasterxml.jackson.databind.JsonNode;
import demo.kafka.models.Reservation;
import demo.kafka.producer.service.MessageProducer;
import demo.kafka.producer.util.Conversion;
import demo.kafka.producer.util.ErrorMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@RequestMapping("/api/v1/messages")
public class MessageController {

    private static final Logger log = LoggerFactory.getLogger(MessageController.class);

    @Autowired
    MessageProducer messageProducer;

    @PostMapping(produces = "application/json", consumes = "application/json")
    public ResponseEntity<JsonNode> sendMessage(@RequestBody JsonNode message) {

        if(!validateUpstreamData(message)){
            return ResponseEntity.badRequest().body((new ErrorMessage("001", "Schema validation failed.")).toJsonNode());
        }
        messageProducer.sendWithTemplate(message, "test-topic");
        return ResponseEntity.ok(message);
    }

    @PostMapping(produces = "application/avro", consumes = "application/avro")
    public ResponseEntity<JsonNode> sendMessage(@RequestBody Reservation reservation) {
        JsonNode jsonNode = Conversion.reservationToJsonNode(reservation);
        if (!validateUpstreamData(jsonNode)) {
            return ResponseEntity.badRequest().body((new ErrorMessage("001", "Schema validation failed.")).toJsonNode());
        }
        messageProducer.sendWithTemplate(jsonNode, "test-topic");
        return ResponseEntity.ok(jsonNode);
    }

    // Validate upstream data
    private boolean validateUpstreamData(JsonNode jsonNode)  {
        return Conversion.validateSchema(jsonNode, log) && validateData(jsonNode);
    }

    private boolean validateData(JsonNode jsonNode) {
        return jsonNode != null && jsonNode.isObject()
                && jsonNode.path("reservationId").asInt(-1) > 0
                && jsonNode.path("eventId").asInt(-1) > 0;
    }

}
