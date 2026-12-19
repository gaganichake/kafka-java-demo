package demo.kafka.consumer.util;

import com.fasterxml.jackson.databind.JsonNode;
import demo.kafka.consumer.exception.InvalidDataException;
import demo.kafka.models.Address;
import demo.kafka.models.Email;
import demo.kafka.models.Name;
import demo.kafka.models.Phone;
import demo.kafka.models.Reservation;
import demo.kafka.models.Site;
import org.apache.avro.AvroRuntimeException;
import org.apache.avro.io.JsonEncoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.avro.specific.SpecificDatumWriter;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Converts a Kafka reservation message (plain JSON, see schema.json) into the Avro JSON encoding
 * of schema.avsc, which is what the reservation service decodes. In Avro JSON, email and phone
 * are nested records, nullable fields are always present, and non-null union values are wrapped,
 * e.g. {"string": "..."}.
 */
public final class ReservationAvroMapper {

    private ReservationAvroMapper() {
    }

    public static String toAvroJson(JsonNode message) throws InvalidDataException {
        try {
            Reservation reservation = toReservation(message);
            ByteArrayOutputStream out = new ByteArrayOutputStream();
            JsonEncoder encoder = EncoderFactory.get().jsonEncoder(Reservation.getClassSchema(), out);
            new SpecificDatumWriter<>(Reservation.class).write(reservation, encoder);
            encoder.flush();
            return out.toString(StandardCharsets.UTF_8);
        } catch (IOException | AvroRuntimeException | NullPointerException e) {
            throw new InvalidDataException("Cannot convert message to Avro Reservation: " + message, e);
        }
    }

    static Reservation toReservation(JsonNode message) {
        JsonNode name = required(message, "name");
        JsonNode address = required(message, "address");

        List<Site> sites = new ArrayList<>();
        for (JsonNode site : required(message, "sites")) {
            sites.add(Site.newBuilder()
                    .setSite(text(site, "site"))
                    .setDate(text(site, "date"))
                    .setStartTime(required(site, "startTime").asLong())
                    .setEndTime(required(site, "endTime").asLong())
                    .build());
        }

        return Reservation.newBuilder()
                .setReservationId(required(message, "reservationId").asInt())
                .setEventId(required(message, "eventId").asInt())
                .setName(Name.newBuilder()
                        .setFirstName(text(name, "firstName"))
                        .setMiddleName(optionalText(name, "middleName"))
                        .setLastName(text(name, "lastName"))
                        .build())
                .setAddress(Address.newBuilder()
                        .setLine1(text(address, "line_1"))
                        .setLine2(optionalText(address, "line_2"))
                        .setCity(text(address, "city"))
                        .setStateCode(text(address, "stateCode"))
                        .setZipCode(text(address, "zipCode"))
                        .setCountryCode(text(address, "countryCode"))
                        .build())
                .setEmail(Email.newBuilder().setEmail(text(message, "email")).build())
                .setPhone(Phone.newBuilder().setPhone(text(message, "phone")).build())
                .setSites(sites)
                .build();
    }

    private static JsonNode required(JsonNode node, String field) {
        JsonNode value = node.get(field);
        if (value == null || value.isNull()) {
            throw new AvroRuntimeException("Missing required field: " + field);
        }
        return value;
    }

    private static String text(JsonNode node, String field) {
        return required(node, field).asText();
    }

    private static String optionalText(JsonNode node, String field) {
        JsonNode value = node.get(field);
        return value == null || value.isNull() ? null : value.asText();
    }
}
