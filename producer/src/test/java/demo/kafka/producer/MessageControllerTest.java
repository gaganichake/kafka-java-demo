package demo.kafka.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import demo.kafka.models.*;
import demo.kafka.producer.controller.MessageController;
import demo.kafka.producer.service.MessageProducer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.List;

public class MessageControllerTest {

    @Mock
    private MessageProducer messageProducer;

    @InjectMocks
    private MessageController messageController;

    private ObjectMapper objectMapper;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        objectMapper = new ObjectMapper();
    }

    @AfterEach
    void tearDown() {

    }

//    @Disabled
    @Test
    void testSendMessage_Success() throws JsonProcessingException {
        // Arrange
        String jsonContent = """
                {
                  "reservationId": 77777,
                  "eventId": 40001,
                  "name": {"firstName": "John", "lastName": "Doe"},
                  "address": {"line_1": "123 Main St", "city": "Anytown", "stateCode": "CA", "zipCode": "12345", "countryCode": "USA"},
                  "email": "john.doe@example.com",
                  "phone": "+1234567890",
                  "sites": [{"site": "N90", "date": "2027-01-01", "startTime": 897908709, "endTime": 897908709}]
                }
                """;
        JsonNode jsonNode = objectMapper.readTree(jsonContent);

        Mockito.doNothing().when(messageProducer).sendWithTemplate(Mockito.any(), Mockito.anyString());

        // Act
        ResponseEntity<JsonNode> responseEntity = messageController.sendMessage(jsonNode);

        // Assert
        Assertions.assertEquals(HttpStatus.OK, responseEntity.getStatusCode());
        Assertions.assertNotNull(responseEntity.getBody());
        Assertions.assertEquals(jsonNode, responseEntity.getBody());
        Mockito.verify(messageProducer, Mockito.times(1)).sendWithTemplate(Mockito.any(), Mockito.anyString());
    }

//    @Disabled
    @Test
    void testSendMessage_Failure() {
        // Arrange
        JsonNode jsonNode = null;

       // Act & Assert
        Assertions.assertThrows(NullPointerException.class, () -> messageController.sendMessage(jsonNode));

        // Assert
        Mockito.verifyNoInteractions(messageProducer);
    }

    @Test
    void testSendAvroMessage_Success() {
        Reservation reservation = validReservation();

        Mockito.doNothing().when(messageProducer).sendWithTemplate(Mockito.any(), Mockito.anyString());

        ResponseEntity<JsonNode> responseEntity = messageController.sendMessage(reservation);

        Assertions.assertEquals(HttpStatus.OK, responseEntity.getStatusCode());
        Assertions.assertEquals(77777, responseEntity.getBody().path("reservationId").asInt());
        Assertions.assertEquals(40001, responseEntity.getBody().path("eventId").asInt());
        Assertions.assertEquals("john.doe@example.com", responseEntity.getBody().path("email").asText());
        Assertions.assertEquals("+1234567890", responseEntity.getBody().path("phone").asText());
        Mockito.verify(messageProducer).sendWithTemplate(Mockito.any(JsonNode.class), Mockito.eq("test-topic"));
    }

    @Test
    void testSendAvroMessage_Failure() {
        Reservation reservation = validReservation();
        reservation.setEventId(0);

        ResponseEntity<JsonNode> responseEntity = messageController.sendMessage(reservation);

        Assertions.assertEquals(HttpStatus.BAD_REQUEST, responseEntity.getStatusCode());
        Assertions.assertEquals("Schema validation failed.", responseEntity.getBody().path("message").asText());
        Mockito.verifyNoInteractions(messageProducer);
    }

    private Reservation validReservation() {
        Name name = new Name("John", null, "Doe");
        Address address = new Address("123 Main St", null, "Anytown", "CA", "12345", "USA");
        Email email = new Email("john.doe@example.com");
        Phone phone = new Phone("+1234567890");
        Site site = new Site("N90", "2027-01-01", 897908709L, 897908709L);
        return new Reservation(77777, 40001, name, address, email, phone, List.of(site));
    }

}
