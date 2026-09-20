package demo.kafka.producer.util;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

public record ErrorMessage(String id, String message) {

    // Shared ObjectMapper instance for better performance
    private static final ObjectMapper MAPPER = new ObjectMapper();

    public ErrorMessage fromJsonNode(JsonNode node) throws Exception {
        return MAPPER.treeToValue(node, ErrorMessage.class);
    }

    public JsonNode toJsonNode() {
        return MAPPER.valueToTree(this);
    }

}
