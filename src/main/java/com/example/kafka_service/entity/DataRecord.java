package com.example.kafka_service.entity;

import jakarta.persistence.*;
import jakarta.validation.constraints.NotNull;
import java.time.LocalDateTime;

@Entity
@Table(name = "data_records")
public class DataRecord {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @NotNull
    @Column(name = "message_key")
    private String messageKey;

    @NotNull
    @Column(name = "message_data", columnDefinition = "TEXT")
    private String messageData;  // Store JSON as text

    @NotNull
    @Column(name = "topic_name")
    private String topicName;

    @Column(name = "partition_number")
    private Integer partitionNumber;

    @Column(name = "offset_number")
    private Long offsetNumber;

    @NotNull
    @Column(name = "processed_at")
    private LocalDateTime processedAt;

    @Column(name = "message_timestamp")
    private LocalDateTime messageTimestamp;

    // Default constructor (required by JPA)
    public DataRecord() {}

    // Business constructor
    public DataRecord(String messageKey, String messageData, String topicName) {
        this.messageKey = messageKey;
        this.messageData = messageData;
        this.topicName = topicName;
        this.processedAt = LocalDateTime.now();
    }

    // Getters and setters for all fields
    public Long getId() { return id; }
    public void setId(Long id) { this.id = id; }

    public String getMessageKey() { return messageKey; }
    public void setMessageKey(String messageKey) { this.messageKey = messageKey; }

    public String getMessageData() { return messageData; }
    public void setMessageData(String messageData) { this.messageData = messageData; }

    public String getTopicName() { return topicName; }
    public void setTopicName(String topicName) { this.topicName = topicName; }

    public Integer getPartitionNumber() { return partitionNumber; }
    public void setPartitionNumber(Integer partitionNumber) { this.partitionNumber = partitionNumber; }

    public Long getOffsetNumber() { return offsetNumber; }
    public void setOffsetNumber(Long offsetNumber) { this.offsetNumber = offsetNumber; }

    public LocalDateTime getProcessedAt() { return processedAt; }
    public void setProcessedAt(LocalDateTime processedAt) { this.processedAt = processedAt; }

    public LocalDateTime getMessageTimestamp() { return messageTimestamp; }
    public void setMessageTimestamp(LocalDateTime messageTimestamp) { this.messageTimestamp = messageTimestamp; }
}
