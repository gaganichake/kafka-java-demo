package demo.kafka.consumer;

import demo.kafka.consumer.service.StandardMessageConsumer;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class ConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ConsumerApplication.class, args);
    }

    // For smoke testing in single container single threaded environment
    // Create a command line runner method to receive messages on application startup
    @Bean
    public CommandLineRunner commandLineRunner(StandardMessageConsumer standardMessageConsumer) {
        return args -> {
            standardMessageConsumer.consumeMessage();
        };
    }
}
