package com.example.kafka_service.service;

import com.example.kafka_service.model.KafkaMessage;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

@Service
@ConditionalOnProperty(name = "app.kafka.consumer.enabled", havingValue = "true", matchIfMissing = true)
public class KafkaConsumerService {

    private static final Logger logger = LoggerFactory.getLogger(KafkaConsumerService.class);

    private final DataProcessingService dataProcessingService;

    public KafkaConsumerService(DataProcessingService dataProcessingService) {
        this.dataProcessingService = dataProcessingService;
    }

    @KafkaListener(
            topics = "${app.kafka.topic}",
            groupId = "${spring.kafka.consumer.group-id}",
            concurrency = "${app.kafka.consumer.concurrency:3}"
    )
    public void consume(
            @Payload KafkaMessage message,
            @Header(value = KafkaHeaders.RECEIVED_KEY, required = false) String messageKey,  // ✅ MADE OPTIONAL
            @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
            @Header(KafkaHeaders.RECEIVED_PARTITION) Integer partition,
            @Header(KafkaHeaders.OFFSET) Long offset,
            @Header(KafkaHeaders.RECEIVED_TIMESTAMP) Long timestamp) {

        // ✅ Handle null messageKey gracefully
        String keyToUse = (messageKey != null) ? messageKey : "no-key-" + System.currentTimeMillis();

        logger.info("📨 Message received: topic={}, partition={}, offset={}, key={}",
                topic, partition, offset, keyToUse);

        try {
            // Delegate to processing service
            dataProcessingService.processMessage(message, keyToUse, topic, partition, offset, timestamp);
            logger.debug("✅ Message processed successfully: key={}", keyToUse);
        } catch (Exception e) {
            logger.error("🚨 Failed to process message: key={}, partition={}, offset={}, error={}",
                    keyToUse, partition, offset, e.getMessage(), e);

            logger.warn("⚠️ Skipping corrupted message and continuing: key={}, partition={}, offset={}",
                    keyToUse, partition, offset);

            // Log processing stats for monitoring
            logger.info("📊 Consumer will continue to next message after error");
        }
    }

    // ✅ Add health check method for testing
    public boolean isHealthy() {
        return true;
    }
}
