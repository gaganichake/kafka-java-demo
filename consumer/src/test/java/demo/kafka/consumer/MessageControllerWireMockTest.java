package demo.kafka.consumer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import demo.kafka.consumer.exception.InvalidDataException;
import demo.kafka.consumer.service.ReservationService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import java.io.IOException;

import static com.github.tomakehurst.wiremock.client.WireMock.*;

// WireMock tests for the call to the reservation service (POST /api/reservation).
public class MessageControllerWireMockTest {

    private static final String PATH = "/api/reservation";

    // A Kafka message as the producer publishes it (plain JSON, see schema.json)
    private static final String MESSAGE = """
            {
              "reservationId": 77777,
              "eventId": 40001,
              "name": {"firstName": "John", "lastName": "Doe"},
              "address": {"line_1": "123 Main St", "line_2": "", "city": "Anytown",
                          "stateCode": "CA", "zipCode": "12345", "countryCode": "USA"},
              "email": "john.doe@example.com",
              "phone": "+1234567890",
              "sites": [{"site": "N90", "date": "2027-01-01", "startTime": 897908709, "endTime": 897908709}]
            }
            """;

    private ReservationService reservationService;
    private ObjectMapper objectMapper;
    private WireMockServer wireMockServer;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        WireMockConfiguration wireMockConfig = WireMockConfiguration.wireMockConfig()
                .bindAddress("127.0.0.1")
                .dynamicPort();
        wireMockServer = new WireMockServer(wireMockConfig);
        wireMockServer.start();
        reservationService = new ReservationService("http://127.0.0.1:" + wireMockServer.port() + PATH);
    }

    @AfterEach
    void tearDown() {
        wireMockServer.stop();
    }

    @Test
    void testSaveReservation_Created() throws IOException {
        // The real service answers 201 Created with a Location header and no body
        wireMockServer.stubFor(post(urlEqualTo(PATH))
                .willReturn(aResponse()
                        .withStatus(HttpStatus.CREATED.value())
                        .withHeader("Location", "http://localhost:8080/api/reservation/77777")));

        JsonNode response = reservationService.saveReservation(objectMapper.readTree(MESSAGE));

        Assertions.assertEquals(201, response.get("status").asInt());
        Assertions.assertEquals("http://localhost:8080/api/reservation/77777", response.get("location").asText());

        // The body must be in Avro JSON encoding
        wireMockServer.verify(postRequestedFor(urlEqualTo(PATH))
                .withRequestBody(matchingJsonPath("$.reservationId", equalTo("77777")))
                .withRequestBody(matchingJsonPath("$.email.email", equalTo("john.doe@example.com")))
                .withRequestBody(matchingJsonPath("$.phone.phone", equalTo("+1234567890")))
                .withRequestBody(matchingJsonPath("$.address.line_2.string", equalTo(""))));

        // Nullable fields must be present, even when the message omits them
        JsonNode sent = objectMapper.readTree(
                wireMockServer.findAll(postRequestedFor(urlEqualTo(PATH))).get(0).getBodyAsString());
        Assertions.assertTrue(sent.get("name").has("middleName"));
        Assertions.assertTrue(sent.get("name").get("middleName").isNull());
    }

    @Test
    void testSaveReservation_JsonBody() throws IOException {
        wireMockServer.stubFor(post(urlEqualTo(PATH))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withStatus(HttpStatus.OK.value())
                        .withBody("{\"transactionId\":\"10000343\"}")));

        JsonNode response = reservationService.saveReservation(objectMapper.readTree(MESSAGE));

        Assertions.assertEquals("10000343", response.get("transactionId").asText());
    }

    @Test
    void testSaveReservation_ServerError() throws IOException {
        wireMockServer.stubFor(post(urlEqualTo(PATH))
                .willReturn(aResponse().withStatus(HttpStatus.INTERNAL_SERVER_ERROR.value())));

        JsonNode message = objectMapper.readTree(MESSAGE);
        Assertions.assertThrows(IOException.class, () -> reservationService.saveReservation(message));
        wireMockServer.verify(postRequestedFor(urlEqualTo(PATH)));
    }

    @Test
    void testSaveReservation_InvalidMessage() throws IOException {
        JsonNode message = objectMapper.readTree("{\"key\":\"value\"}");
        Assertions.assertThrows(InvalidDataException.class, () -> reservationService.saveReservation(message));
        wireMockServer.verify(0, postRequestedFor(urlEqualTo(PATH)));
    }
}
