package demo.kafka.consumer.util;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import org.slf4j.Logger;
import org.springframework.core.io.ClassPathResource;

import java.io.IOException;
import java.io.InputStream;
import java.util.Set;

public class Conversion {

    private static final ObjectMapper objectMapper = new ObjectMapper();

    public static String toString(JsonNode jsonNode) {
        try {
            return objectMapper.writeValueAsString(jsonNode);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error converting Object to String", e);
        }
    }

    public static JsonNode toJsonNode(String json) {
        try {
            return objectMapper.readTree(json);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error converting String to Object", e);
        }
    }

    public static <T> T toObject(String json, Class<T> clazz) {
        try {
            return objectMapper.readValue(json, clazz);
        } catch (JsonProcessingException e) {
            throw new RuntimeException("Error converting String to Object", e);
        }
    }

    public static Boolean validateSchema(String json, Logger log) {
        return validateSchema(toJsonNode(json), log);
    }

    public static Boolean validateSchema(JsonNode jsonNode, Logger log) {
        JsonSchemaFactory factory = JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012);
        // 1. Load the schema file from the classpath
        try (InputStream schemaStream = new ClassPathResource("reservation.json").getInputStream()) {

            // 2. Pass the InputStream directly to the factory
            JsonSchema schema = factory.getSchema(schemaStream);

            // 3. Validate
            Set<ValidationMessage> errors = schema.validate(jsonNode);

            if (!errors.isEmpty()) {
                errors.forEach(error -> log.error("Validation Error: {}", error.getMessage()));
                return false;
            }
        } catch (IOException e) {
            log.error(e.getMessage());
            return false;
        }
        return true;
    }

}
