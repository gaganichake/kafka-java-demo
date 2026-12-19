package demo.kafka.archival.util;

import com.fasterxml.jackson.databind.JsonNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import org.slf4j.Logger;
import org.springframework.core.io.ClassPathResource;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Set;

public final class Conversion {

    // Loaded once: parsing the schema for every message is wasted work.
    private static final JsonSchema RESERVATION_SCHEMA = loadSchema("reservation.json");

    private Conversion() {
    }

    public static boolean validateSchema(JsonNode jsonNode, Logger log) {
        if (jsonNode == null) {
            log.error("Validation Error: message is empty");
            return false;
        }
        Set<ValidationMessage> errors = RESERVATION_SCHEMA.validate(jsonNode);
        errors.forEach(error -> log.error("Validation Error: {}", error.getMessage()));
        return errors.isEmpty();
    }

    private static JsonSchema loadSchema(String resource) {
        try (InputStream schemaStream = new ClassPathResource(resource).getInputStream()) {
            return JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012).getSchema(schemaStream);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot load JSON schema " + resource, e);
        }
    }
}
