package com.example.kafka_service.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import jakarta.validation.constraints.NotBlank;
import java.time.LocalDateTime;
import java.util.Map;

public class KafkaMessage {

    @NotBlank(message = "Message ID is required")
    @JsonProperty("id")
    private String id;

    @JsonProperty("data")
    private Map<String, Object> data;  // Flexible data structure

    @JsonProperty("timestamp")
    private LocalDateTime timestamp;

    @JsonProperty("source")
    private String source;  // Which system sent this message

    @JsonProperty("eventType")
    private String eventType;  // What kind of event this represents

    // Default constructor (required for JSON deserialization)
    public KafkaMessage() {}

    // Business constructor
    public KafkaMessage(String id, Map<String, Object> data, String source, String eventType) {
        this.id = id;
        this.data = data;
        this.source = source;
        this.eventType = eventType;
        this.timestamp = LocalDateTime.now();
    }

    // Getters and setters
    public String getId() { return id; }
    public void setId(String id) { this.id = id; }

    public Map<String, Object> getData() { return data; }
    public void setData(Map<String, Object> data) { this.data = data; }

    public LocalDateTime getTimestamp() { return timestamp; }
    public void setTimestamp(LocalDateTime timestamp) { this.timestamp = timestamp; }

    public String getSource() { return source; }
    public void setSource(String source) { this.source = source; }

    public String getEventType() { return eventType; }
    public void setEventType(String eventType) { this.eventType = eventType; }
}
