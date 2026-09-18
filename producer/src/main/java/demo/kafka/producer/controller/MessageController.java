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

import java.util.concurrent.ExecutionException;

@RestController
@RequestMapping("/api/v1/messages")
public class MessageController {

    private static final Logger log = LoggerFactory.getLogger(MessageController.class);

    @Autowired
    MessageProducer messageProducer;

    @PostMapping(produces = "application/json", consumes = "application/json")
    public ResponseEntity<JsonNode> sendMessage(@RequestBody JsonNode message) throws InterruptedException, ExecutionException {

        if(!validateUpstreamData(message)){
            return ResponseEntity.badRequest().body((new ErrorMessage("001", "Schema validation failed.")).toJsonNode());
        }
        messageProducer.sendWithTemplate(message, "test-topic");
        return ResponseEntity.ok(message);
    }

    @PostMapping(produces = "application/avro", consumes = "application/avro")
    public ResponseEntity<JsonNode> sendMessage(@RequestBody Reservation reservation) throws InterruptedException, ExecutionException {

        //TODO Convert Reservation to JsonNode
        JsonNode jsonNode = null;
        validateUpstreamData(jsonNode);
        messageProducer.sendWithTemplate(jsonNode, "test-topic");
        return ResponseEntity.ok(jsonNode);
    }

    // Validate upstream data
    private boolean validateUpstreamData(JsonNode jsonNode)  {
        if(Conversion.validateSchema(jsonNode, log)){
            // Now, add field validations here
            //TODO
            return true;
        }
        return false;
    }

}
