package demo.kafka.producer;

import io.restassured.RestAssured;
import io.restassured.http.ContentType;
import io.restassured.module.jsv.JsonSchemaValidator;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.io.ClassPathResource;

import java.io.IOException;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.DEFINED_PORT)
public class MessageControllerRestAssuredTest {

    @BeforeAll
    static void setUp() {
        RestAssured.baseURI = "http://localhost";
        RestAssured.port = 8080;
    }

//    @Disabled("Requires running Kafka cluster")
    @Test
    void testSendMessage_Success() throws IOException {
        RestAssured.given()
            .contentType(ContentType.JSON)
            .body(new ClassPathResource("request_payload.json").getFile()) // Assuming you have a JSON file in src/test/resources named request_payload.json
            .when()
            .post("/api/v1/messages")
            .then()
            .statusCode(200)
                .contentType(ContentType.JSON)
                .body(JsonSchemaValidator.matchesJsonSchemaInClasspath("schema.json"))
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
