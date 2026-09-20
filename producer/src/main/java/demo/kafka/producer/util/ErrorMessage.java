package demo.kafka.producer.util;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public class ErrorMessage {

    // Shared ObjectMapper instance for better performance
    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final String id;
    private final String message;

    public ErrorMessage(String id, String message) {
        this.id = id;
        this.message = message;
    }

    public String getId() {
        return id;
    }

    public String getMessage() {
        return message;
    }

    public ErrorMessage fromJsonNode(JsonNode node) throws Exception {
        return MAPPER.treeToValue(node, ErrorMessage.class);
    }

    public JsonNode toJsonNode() {
        return MAPPER.valueToTree(this);
    }

}
