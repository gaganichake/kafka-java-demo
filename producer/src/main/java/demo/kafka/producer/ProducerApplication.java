package demo.kafka.producer;

import demo.kafka.producer.service.MessageProducer;
import demo.kafka.producer.util.Conversion;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

import java.util.Random;
import java.util.UUID;

@SpringBootApplication
public class ProducerApplication {

    private static final Logger log = LoggerFactory.getLogger(ProducerApplication.class);
    public static void main(String[] args) {
        log.info("Starting Producer Application...");
        org.springframework.boot.SpringApplication.run(ProducerApplication.class, args);
    }

    @Bean
    public CommandLineRunner commandLineRunner(MessageProducer messageProducer) {
        Random random = new Random();
        Integer randomId = random.nextInt((99999 - 10000) + 1) + 10000;// Formula: random.nextInt((max - min) + 1) + min
        return args -> {
            String jsonString = """
                    {
                    "reservationId": %d,
                    "eventId": 30005,
                    "name": {"firstName": "John", "middleName": "", "lastName": "Doe"},
                    "email": "john.doe@example.com",
                    "address": {"line_1": "123 Main St", "city": "Anytown", "stateCode": "CA", "zipCode": "12345", "countryCode": "US"},
                    "phone": "1231234234",
                    "sites": [
                        {"site": "N90", "date": "2027-01-01", "startTime": %d, "endTime": %d }
                        ]
                    }
                """.formatted(randomId, System.currentTimeMillis(), System.currentTimeMillis() + 1000L*60*60*24);

            //log.info("Test payload: {}", jsonString);
            //messageProducer.sendWithMessageProducer(Conversion.toJsonNode(jsonString), "test-topic");
            log.info("Producer Application started successfully.");
        };
    }
}

