package demo.kafka.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import demo.kafka.consumer.service.MessageConsumer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.mockito.Mock;
import org.mockito.MockitoAnnotations;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.concurrent.ExecutionException;

import static com.github.tomakehurst.wiremock.client.WireMock.*;

// The controller doesn't make HTTP requests — it just sends to Kafka. The WireMock tests don't apply here.
public class MessageControllerWireMockTest {

    @Mock
    private MessageConsumer messageProducer;

    private ObjectMapper objectMapper;
    private WireMockServer wireMockServer;

    @BeforeEach
    void setUp() {
        MockitoAnnotations.openMocks(this);
        objectMapper = new ObjectMapper();
        WireMockConfiguration wireMockConfig = WireMockConfiguration.wireMockConfig()
                .bindAddress("localhost")
                .port(8080);
        wireMockServer = new WireMockServer(wireMockConfig);
        wireMockServer.start();
    }

    @AfterEach
    void tearDown() {
        wireMockServer.stop();
    }

    @Disabled("Controller does not make HTTP requests; uses Kafka producer instead")
    @Test
    void testSendMessage_Success() throws InterruptedException, ExecutionException, JsonProcessingException {
        // Arrange
        String jsonContent = "{\"key\":\"value\"}";
        JsonNode jsonNode = objectMapper.readTree(jsonContent);

        stubFor(post(urlEqualTo("/api/vi/message"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withStatus(HttpStatus.OK.value())
                        .withBody("{\"message\":\"value\"}")));

        // Act
        ResponseEntity<?> response = messageProducer.sendMessage(jsonNode);

        // Assert
        assert response.getStatusCode() == HttpStatus.OK;
        verify(postRequestedFor(urlEqualTo("/api/vi/message")));
    }

    @Disabled("Controller does not make HTTP requests; uses Kafka producer instead")
    @Test
    void testSendMessage_Failure() throws InterruptedException, ExecutionException, JsonProcessingException {
        // Arrange
        String jsonContent = "{\"key\":\"value\"}";
        JsonNode jsonNode = objectMapper.readTree(jsonContent);

        stubFor(post(urlEqualTo("/api/vi/message"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withStatus(HttpStatus.INTERNAL_SERVER_ERROR.value())
                        .withBody("Internal Server Error")));

        // Act
        ResponseEntity<?> response = messageProducer.sendMessage(jsonNode);

        // Assert
        assert response.getStatusCode() == HttpStatus.INTERNAL_SERVER_ERROR;
        verify(postRequestedFor(urlEqualTo("/api/vi/message")));
    }
}
