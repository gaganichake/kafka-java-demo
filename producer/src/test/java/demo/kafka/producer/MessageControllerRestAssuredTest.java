package demo.kafka.producer;

import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import io.restassured.module.jsv.JsonSchemaValidator;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.core.io.ClassPathResource;

import java.io.IOException;

// Starts the producer on a random free port, so the test does not clash with anything on 8080.
// Requires the Kafka brokers from docker-compose (localhost:19092, 29092, 39092).
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
public class MessageControllerRestAssuredTest {

    @LocalServerPort
    private int port;

    @BeforeEach
    void setUp() {
        RestAssured.baseURI = "http://localhost";
        RestAssured.port = port;
    }

//    @Disabled("Requires running Kafka cluster")
    @Test
    void testSendMessage_Success() throws IOException {
        RestAssured.given()
            .contentType(ContentType.JSON)
                .body(new ClassPathResource("reservation_payload.json").getFile()) // Assuming you have a JSON file in src/test/resources named request_payload.json
            .when()
            .post("/api/v1/messages")
            .then()
            .statusCode(200)
                .contentType(ContentType.JSON)
                .body(JsonSchemaValidator.matchesJsonSchemaInClasspath("reservation.json"))
                .body("sites.size()", Matchers.greaterThan(0))
                .time(Matchers.lessThan(4000L)); // Response time should be less than 2 seconds
    }

//    @Disabled("Requires running Kafka cluster")
    @Test
    void testSendMessage_Failure() {
        RestAssured.given()
                .contentType(ContentType.JSON)
                .body("")
                .when()
                .post("/api/v1/messages")
                .then()
                .statusCode(400)
                .time(Matchers.lessThan(1000L)); // Response time should be less than 1 seconds
    }

}
