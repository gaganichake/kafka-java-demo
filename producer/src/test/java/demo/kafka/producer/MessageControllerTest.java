package demo.kafka.producer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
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

import java.util.concurrent.ExecutionException;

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
    void testSendMessage_Success() throws InterruptedException, ExecutionException, JsonProcessingException {
        // Arrange
        String jsonContent = "{\"message\":\"value\"}";
        JsonNode jsonNode = objectMapper.readTree(jsonContent);

        Mockito.doNothing().when(messageProducer).sendWithTemplate(Mockito.any(), Mockito.anyString());

        // Act
        ResponseEntity<JsonNode> responseEntity = messageController.sendMessage(jsonNode);

        // Assert
        Assertions.assertEquals(HttpStatus.OK, responseEntity.getStatusCode());
        Assertions.assertNotNull(responseEntity.getBody());
        Assertions.assertEquals(jsonContent, responseEntity.getBody().toString());
        Mockito.verify(messageProducer, Mockito.times(1)).sendWithTemplate(Mockito.any(), Mockito.anyString());
    }

//    @Disabled
    @Test
    void testSendMessage_Failure() {
        // Arrange
        JsonNode jsonNode = null;

       // Act & Assert
        Assertions.assertThrows(NullPointerException.class, () -> {
            messageController.sendMessage(jsonNode);
        });

        // Assert
        Mockito.verifyNoInteractions(messageProducer);
    }

}
