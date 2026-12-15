package demo.kafka.producer.config;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import demo.kafka.models.*;
import org.apache.avro.io.DecoderFactory;
import org.apache.avro.io.JsonDecoder;
import org.apache.avro.specific.SpecificDatumReader;
import org.springframework.http.HttpInputMessage;
import org.springframework.http.HttpOutputMessage;
import org.springframework.http.MediaType;
import org.springframework.http.converter.AbstractHttpMessageConverter;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.http.converter.HttpMessageNotWritableException;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class ReservationAvroHttpMessageConverter extends AbstractHttpMessageConverter<Reservation> {

    public ReservationAvroHttpMessageConverter() {
        super(MediaType.parseMediaType("application/avro"));
    }

    @Override
    protected boolean supports(Class<?> clazz) {
        return Reservation.class.isAssignableFrom(clazz);
    }

    @Override
    protected Reservation readInternal(Class<? extends Reservation> clazz, HttpInputMessage inputMessage)
            throws IOException, HttpMessageNotReadableException {
        byte[] bytes = inputMessage.getBody().readAllBytes();
        if (bytes.length == 0) {
            throw new HttpMessageNotReadableException("Avro request body is empty", inputMessage);
        }

        String body = new String(bytes, StandardCharsets.UTF_8).trim();
        if (body.startsWith("{")) {
            try {
                JsonDecoder decoder = DecoderFactory.get().jsonDecoder(Reservation.SCHEMA$, body);
                SpecificDatumReader<Reservation> reader = new SpecificDatumReader<>(Reservation.SCHEMA$);
                return reader.read(null, decoder);
            } catch (IOException | RuntimeException avroException) {
                try {
                    return readJsonReservation(body);
                } catch (IOException | RuntimeException jsonException) {
                    throw new HttpMessageNotReadableException("Invalid Avro JSON request body", jsonException, inputMessage);
                }
            }
        }

        try {
            return Reservation.fromByteBuffer(ByteBuffer.wrap(bytes));
        } catch (IOException | RuntimeException headerException) {
            try {
                return new SpecificDatumReader<Reservation>(Reservation.SCHEMA$)
                        .read(null, DecoderFactory.get().binaryDecoder(bytes, null));
            } catch (IOException | RuntimeException binaryException) {
                throw new HttpMessageNotReadableException("Invalid Avro binary request body", binaryException, inputMessage);
            }
        }
    }

    @Override
    protected void writeInternal(Reservation reservation, HttpOutputMessage outputMessage)
            throws IOException, HttpMessageNotWritableException {
        ByteBuffer encoded = reservation.toByteBuffer();
        byte[] bytes = new byte[encoded.remaining()];
        encoded.get(bytes);
        outputMessage.getBody().write(bytes);
    }

    private Reservation readJsonReservation(String body) throws IOException {
        JsonNode json = new ObjectMapper().readTree(body);
        JsonNode nameJson = json.required("name");
        JsonNode addressJson = json.required("address");
        JsonNode emailJson = json.required("email");
        JsonNode phoneJson = json.required("phone");

        Name name = new Name(
                nameJson.required("firstName").textValue(),
                nameJson.path("middleName").isTextual() ? nameJson.path("middleName").textValue() : null,
                nameJson.required("lastName").textValue());

        Address address = new Address(
                addressJson.required("line_1").textValue(),
                addressJson.path("line_2").isTextual() ? addressJson.path("line_2").textValue() : null,
                addressJson.required("city").textValue(),
                addressJson.required("stateCode").textValue(),
                addressJson.required("zipCode").textValue(),
                addressJson.required("countryCode").textValue());

        Email email = new Email(emailJson.isTextual() ? emailJson.textValue() : emailJson.required("email").textValue());
        Phone phone = new Phone(phoneJson.isTextual() ? phoneJson.textValue() : phoneJson.required("phone").textValue());

        List<Site> sites = new ArrayList<>();
        for (JsonNode siteJson : json.required("sites")) {
            sites.add(new Site(
                    siteJson.required("site").textValue(),
                    siteJson.required("date").textValue(),
                    siteJson.required("startTime").longValue(),
                    siteJson.required("endTime").longValue()));
        }

        return new Reservation(
                json.required("reservationId").intValue(),
                json.required("eventId").intValue(),
                name,
                address,
                email,
                phone,
                sites);
    }
}
