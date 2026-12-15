package demo.kafka.consumer;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class ConsumerApplication {

    public static void main(String[] args) {
        SpringApplication.run(ConsumerApplication.class, args);
    }

    // Uncomment to run the plain KafkaConsumer loop for single-container smoke testing.
    // @Bean
    // public CommandLineRunner commandLineRunner(StandardMessageConsumer standardMessageConsumer) {
    //     return args -> standardMessageConsumer.consumeMessage();
    // }
}
