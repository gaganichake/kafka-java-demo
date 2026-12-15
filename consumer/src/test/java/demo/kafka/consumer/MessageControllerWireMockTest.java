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

import java.io.IOException;

import static com.github.tomakehurst.wiremock.client.WireMock.*;

// WireMock tests to validate data returned from downstream APIs.
public class MessageControllerWireMockTest {

    private DownstreamService downStreamService;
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
        downStreamService = new DownstreamService(
                "http://127.0.0.1:" + wireMockServer.port() + "/downstream/api/v1/message");
    }

    @AfterEach
    void tearDown() {
        wireMockServer.stop();
    }

    @Test
    void testSendMessage_Success() throws JsonProcessingException, IOException {
        // Arrange
        String jsonContent = "{\"key\":\"value\"}";
        JsonNode jsonNode = objectMapper.readTree(jsonContent);

        // Simulate downstream call
        wireMockServer.stubFor(post(urlEqualTo("/downstream/api/v1/message"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withStatus(HttpStatus.OK.value())
                        .withBody("""
                                {"transactionId":"10000343","message":"processed successfully"}
                                """)));

        // Act
        JsonNode response = downStreamService.downstreamData(jsonNode);

        // Assert
        wireMockServer.verify(postRequestedFor(urlEqualTo("/downstream/api/v1/message")));
        assert response != null && !response.get("transactionId").isNull();
    }

    @Test
    void testSendMessage_Failure() throws JsonProcessingException {
        // Arrange
        String jsonContent = "{\"key\":\"value\"}";
        JsonNode jsonNode = objectMapper.readTree(jsonContent);

        // Simulate downstream call
        wireMockServer.stubFor(post(urlEqualTo("/downstream/api/v1/message"))
                .willReturn(aResponse()
                        .withHeader("Content-Type", "application/json")
                        .withStatus(HttpStatus.INTERNAL_SERVER_ERROR.value())
                        .withBody("""
                                {"transactionId":null,"message":"Internal Server Error"}
                                """)));

        // Act
        org.junit.jupiter.api.Assertions.assertThrows(IOException.class,
                () -> downStreamService.downstreamData(jsonNode));
        wireMockServer.verify(postRequestedFor(urlEqualTo("/downstream/api/v1/message")));
    }
}
