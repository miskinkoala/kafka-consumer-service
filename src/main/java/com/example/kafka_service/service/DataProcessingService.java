package com.example.kafka_service.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.example.kafka_service.entity.DataRecord;
import com.example.kafka_service.model.KafkaMessage;
import com.example.kafka_service.repository.DataRecordRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.List;

@Service
@Transactional
public class DataProcessingService {

    private static final Logger logger = LoggerFactory.getLogger(DataProcessingService.class);

    private final DataRecordRepository dataRecordRepository;
    private final ObjectMapper objectMapper;
    private final List<DataRecord> batchBuffer;
    private final int batchSize;

    public DataProcessingService(
            DataRecordRepository dataRecordRepository,
            ObjectMapper objectMapper,
            @Value("${app.database.batch-size:100}") int batchSize) {
        this.dataRecordRepository = dataRecordRepository;
        this.objectMapper = objectMapper;
        this.batchSize = batchSize;
        this.batchBuffer = new ArrayList<>();
    }

    // Main method to process incoming Kafka messages
    public void processMessage(
            KafkaMessage message,
            String messageKey,
            String topicName,
            Integer partition,
            Long offset,
            Long timestamp) {

        try {
            logger.debug("Processing message: key={}, topic={}, partition={}, offset={}",
                    messageKey, topicName, partition, offset);

            // Convert message to JSON string for storage
            String messageData = objectMapper.writeValueAsString(message);

            // Create database record
            DataRecord record = new DataRecord(messageKey, messageData, topicName);
            record.setPartitionNumber(partition);
            record.setOffsetNumber(offset);

            // Convert Kafka timestamp to LocalDateTime
            if (timestamp != null) {
                record.setMessageTimestamp(
                        LocalDateTime.ofInstant(Instant.ofEpochMilli(timestamp), ZoneId.systemDefault())
                );
            }

            // ✅ OPTIMIZED: Handle batch-size=1 immediately for real-time processing
            if (batchSize == 1) {
                // For real-time processing (batch-size=1), save immediately
                try {
                    record.setProcessedAt(LocalDateTime.now());
                    dataRecordRepository.save(record);
                    logger.info("✅ Record saved immediately: key={}, topic={}, partition={}, offset={}",
                            messageKey, topicName, partition, offset);
                } catch (Exception e) {
                    logger.error("❌ Failed to save record immediately: key={}, error={}", messageKey, e.getMessage());
                    throw e;
                }
            } else {
                // Original batch logic for batch-size > 1
                synchronized (batchBuffer) {
                    batchBuffer.add(record);
                    if (batchBuffer.size() >= batchSize) {
                        flushBatch();
                    }
                }
            }

            logger.debug("Message processed successfully: key={}", messageKey);

        } catch (JsonProcessingException e) {
            logger.error("Failed to serialize message data: key={}, error={}", messageKey, e.getMessage());
            throw new RuntimeException("Failed to process message", e);
        }
    }

    // Save accumulated batch to database
    public void flushBatch() {
        synchronized (batchBuffer) {
            if (!batchBuffer.isEmpty()) {
                try {
                    dataRecordRepository.saveAll(new ArrayList<>(batchBuffer));
                    logger.info("Batch saved: {} records", batchBuffer.size());
                    batchBuffer.clear();
                } catch (Exception e) {
                    logger.error("Failed to save batch: {}", e.getMessage());
                    throw e;
                }
            }
        }
    }

    // Add this method for test scenarios
    public void forceFlush() {
        flushBatch();
    }


    // Methods for health checks and monitoring
    public long getTotalRecordsCount() {
        return dataRecordRepository.count();
    }

    public List<DataRecord> getRecentRecords(int hours) {
        LocalDateTime since = LocalDateTime.now().minusHours(hours);
        return dataRecordRepository.findRecentRecords(since);
    }
}
