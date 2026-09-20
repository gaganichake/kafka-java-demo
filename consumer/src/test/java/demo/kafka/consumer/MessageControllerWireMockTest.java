package demo.kafka.consumer;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import demo.kafka.consumer.service.DownstreamService;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpStatus;

import java.net.URISyntaxException;

import static com.github.tomakehurst.wiremock.client.WireMock.*;

// WireMock tests to validate data returned from downstream APIs.
public class MessageControllerWireMockTest {

    private DownstreamService downStreamService;
    private ObjectMapper objectMapper;
    private WireMockServer wireMockServer;

    @BeforeEach
    void setUp() {
        objectMapper = new ObjectMapper();
        downStreamService = new DownstreamService();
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

    @Test
    void testSendMessage_Success() throws JsonProcessingException, URISyntaxException {
        // Arrange
        String jsonContent = "{\"key\":\"value\"}";
        JsonNode jsonNode = objectMapper.readTree(jsonContent);

        // Simulate downstream call
        stubFor(post(urlEqualTo("/downstream/api/v1/message"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withStatus(HttpStatus.OK.value())
                        .withBody("""
                                {"transactionId":"10000343","message":"processed successfully"}
                                """)));

        // Act
        JsonNode response = downStreamService.downstreamData(jsonNode);

        // Assert
        verify(postRequestedFor(urlEqualTo("/downstream/api/v1/message")));
        assert response != null && !response.get("transactionId").isNull();
    }

    @Test
    void testSendMessage_Failure() throws JsonProcessingException, URISyntaxException {
        // Arrange
        String jsonContent = "{\"key\":\"value\"}";
        JsonNode jsonNode = objectMapper.readTree(jsonContent);

        // Simulate downstream call
        stubFor(post(urlEqualTo("/downstream/api/v1/message"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withStatus(HttpStatus.INTERNAL_SERVER_ERROR.value())
                        .withBody("""
                                {"transactionId":null,"message":"Internal Server Error"}
                                """)));

        // Act
        JsonNode response = downStreamService.downstreamData(jsonNode);

        // Assert
        verify(postRequestedFor(urlEqualTo("/downstream/api/v1/message")));
        assert response != null && response.get("transactionId").isNull();
    }
}
