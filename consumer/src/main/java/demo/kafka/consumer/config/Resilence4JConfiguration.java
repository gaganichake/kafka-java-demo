package demo.kafka.consumer.config;

import demo.kafka.consumer.exception.InvalidDataException;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.retry.RetryConfig;
import io.github.resilience4j.retry.RetryRegistry;
import io.github.resilience4j.timelimiter.TimeLimiterConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.cloud.circuitbreaker.resilience4j.Resilience4JCircuitBreakerFactory;
import org.springframework.cloud.client.circuitbreaker.Customizer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.concurrent.TimeoutException;

@Configuration
public class Resilence4JConfiguration {

    private static final Logger log = LoggerFactory.getLogger(Resilence4JConfiguration.class);

    @Bean
    public Customizer<Resilience4JCircuitBreakerFactory> circuitBreakerFactory() {

        CircuitBreakerConfig circuitBreakerConfig = CircuitBreakerConfig.custom()
                .minimumNumberOfCalls(5) // At least 5 calls (failed + success) must be recorded per sliding window period
                .slidingWindowType(CircuitBreakerConfig.SlidingWindowType.COUNT_BASED) // default; Use count-based sliding window
                .slidingWindowSize(5) // Use the last 5 calls to calculate failure rate
                .failureRateThreshold(50) // Open circuit if 50% of calls fail (if 3 call fail during the sliding window of size 5)
                .waitDurationInOpenState(java.time.Duration.ofSeconds(30)) // Circuit will be open for 30 seconds before turning to half open
                .maxWaitDurationInHalfOpenState(java.time.Duration.ofSeconds(10)) // Circuit is half open for 10 seconds
                .permittedNumberOfCallsInHalfOpenState(1) // Number of permitted calls in half open state. Only 1 call will be allowed withing 10 seconds.
                .build();

        // After a wait time duration (30 sec) has elapsed, the CircuitBreaker will transition to half-open state from open state.
        // In half-open state, only 1 call will be allowed to pass through.
        // If that call is successful, the CircuitBreaker will transition back to closed state.
        // If that call fails, the CircuitBreaker will transition back to open state for another 30 seconds.
        log.info("Resilience4J Circuit Breaker Configuration: {}", circuitBreakerConfig);

        TimeLimiterConfig timeLimiterConfig = TimeLimiterConfig.custom()
                .timeoutDuration(java.time.Duration.ofSeconds(10)) // Must exceed the retry budget: 3 attempts x 2s HTTP timeout + 2 x 1s wait = 8s
                .build();
        log.info("Resilience4J TimeLimiter Configuration: {}", timeLimiterConfig);

        return factory -> factory.configure(builder -> builder
                .circuitBreakerConfig(circuitBreakerConfig)
                .timeLimiterConfig(timeLimiterConfig), "downstreamServiceCircuitBreaker"); // Must match the id used in MessageConsumer
    }

    @Bean
    public RetryRegistry retryRegistry() {

        RetryConfig retryConfig = RetryConfig.custom()
                .maxAttempts(3) // Maximum number of retry attempts (Default 3). Note that Kafka Listener will also retry 10 times, making total 30 retry attempts.
                .waitDuration(Duration.ofSeconds(1)) // Wait duration between retry attempts
                .retryExceptions(
                        IOException.class,
                        UncheckedIOException.class,
                        TimeoutException.class
                )
                .ignoreExceptions(
                        IllegalArgumentException.class,
                        InvalidDataException.class
                )
                .build();

        log.info("Resilience4J Retry Registry: {}", retryConfig);
        return RetryRegistry.of(retryConfig);
    }
}
