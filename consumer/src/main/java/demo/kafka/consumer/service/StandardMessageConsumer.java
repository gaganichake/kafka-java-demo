package demo.kafka.consumer.service;

import com.fasterxml.jackson.databind.JsonNode;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;

// StandardMessageConsumer for single container single threaded environment
@Service
public class StandardMessageConsumer {

    private static final Logger log = LoggerFactory.getLogger(StandardMessageConsumer.class);

    @Autowired
    KafkaConsumer<String, JsonNode> kafkaConsumer;

    // Simple in-memory deduplication cache for demo purposes
    // Note: In production, use a sliding window cache (like Redis, Caffeine, or RocksDB)
    // to prevent this Set from growing indefinitely and causing an OutOfMemoryError.
    private final Set<String> processedKeysCache = Collections.synchronizedSet(new HashSet<>());

    public void consumeMessage(){

        kafkaConsumer.subscribe(Collections.singletonList("test-topic"));

        try {
            while (true) {
                ConsumerRecords<String, JsonNode> records = kafkaConsumer.poll(Duration.ofMillis(100));

                for (ConsumerRecord<String, JsonNode> record : records) {
                    log.info("Consumer Record: {}, from topic: {}, partition: {}, offset: {}",
                            record.value(),  record.topic(), record.partition(), record.offset());

                    String key = record.key();
                    JsonNode value = record.value();

                    // Defensive programming: handle legacy data or unexpected null keys safely
                    if (key == null) {
                        log.info("Skipping record due to missing key: " + value);
                        continue;
                    }

                    // 2. DEDUPLICATION LOGIC
                    if (isDuplicate(key)) {
                        log.info("Duplicate detected for key: " + key + ". Skipping.");
                        continue;
                    }

                    // 3. JOIN STREAM READY LOGIC
                    // Since standard consumers process sequentially, you can manually join
                    // this record with local state or store it in an internal state-store.
                    processAndJoin(key, value);

                    // Track processed keys to prevent processing them again
                    rememberKey(key);
                }
            }
        } finally {
            kafkaConsumer.unsubscribe();
            kafkaConsumer.close();
        }
        // Since we did not acknowledge any message, all messages will be retained in Kafka topic
    }

    private void rememberKey(String key) {
        processedKeysCache.add(key);
    }

    private boolean isDuplicate(String key) {
        return processedKeysCache.contains(key);
    }

    private void processAndJoin(String key, JsonNode value) {
        // Your core business logic goes here
        log.info("Processing ordered & deduplicated record: Key=" + key + ", Value=" + value);
    }
}
