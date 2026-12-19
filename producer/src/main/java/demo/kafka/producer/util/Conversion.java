package demo.kafka.producer.util;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import demo.kafka.models.Reservation;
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

    public static JsonNode reservationToJsonNode(Reservation reservation) {
        ObjectNode json = objectMapper.createObjectNode();
        json.put("reservationId", reservation.getReservationId());
        json.put("eventId", reservation.getEventId());

        if (reservation.getName() != null) {
            ObjectNode name = json.putObject("name");
            name.put("firstName", reservation.getName().getFirstName().toString());
            if (reservation.getName().getMiddleName() != null) {
                name.put("middleName", reservation.getName().getMiddleName().toString());
            }
            name.put("lastName", reservation.getName().getLastName().toString());
        }

        if (reservation.getAddress() != null) {
            ObjectNode address = json.putObject("address");
            address.put("line_1", reservation.getAddress().getLine1().toString());
            if (reservation.getAddress().getLine2() != null) {
                address.put("line_2", reservation.getAddress().getLine2().toString());
            }
            address.put("city", reservation.getAddress().getCity().toString());
            address.put("stateCode", reservation.getAddress().getStateCode().toString());
            address.put("zipCode", reservation.getAddress().getZipCode().toString());
            address.put("countryCode", reservation.getAddress().getCountryCode().toString());
        }

        if (reservation.getEmail() != null) {
            json.put("email", reservation.getEmail().getEmail().toString());
        }
        if (reservation.getPhone() != null) {
            json.put("phone", reservation.getPhone().getPhone().toString());
        }

        if (reservation.getSites() != null) {
            ArrayNode sites = json.putArray("sites");
            reservation.getSites().forEach(site -> {
                ObjectNode item = sites.addObject();
                item.put("site", site.getSite().toString());
                item.put("date", site.getDate().toString());
                item.put("startTime", site.getStartTime());
                item.put("endTime", site.getEndTime());
            });
        }
        return json;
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
