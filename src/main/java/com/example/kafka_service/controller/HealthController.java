package com.example.kafka_service.controller;

import com.example.kafka_service.service.DataProcessingService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import javax.sql.DataSource;
import java.sql.Connection;
import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/health")
public class HealthController {

    @Autowired
    private DataSource dataSource;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private DataProcessingService dataProcessingService;

    @GetMapping
    public ResponseEntity<Map<String, Object>> getHealth() {
        Map<String, Object> health = checkApplicationHealth();

        String status = (String) health.get("status");
        if ("UP".equals(status)) {
            return ResponseEntity.ok(health);
        } else {
            return ResponseEntity.status(503).body(health);
        }
    }

    @GetMapping("/detailed")
    public ResponseEntity<Map<String, Object>> getDetailedHealth() {
        Map<String, Object> healthDetails = new HashMap<>();
        healthDetails.put("application", checkApplicationHealth());
        healthDetails.put("database", checkDatabaseHealth());
        healthDetails.put("kafka", checkKafkaHealth());
        healthDetails.put("metrics", getApplicationMetrics());
        return ResponseEntity.ok(healthDetails);
    }

    private Map<String, Object> checkApplicationHealth() {
        Map<String, Object> health = new HashMap<>();

        try {
            boolean dbHealthy = isDatabaseHealthy();
            boolean kafkaHealthy = isKafkaHealthy();

            if (!dbHealthy) {
                health.put("status", "DOWN");
                health.put("reason", "Database connection failed");
                return health;
            }

            if (!kafkaHealthy) {
                health.put("status", "DOWN");
                health.put("reason", "Kafka connection failed");
                return health;
            }

            health.put("status", "UP");
            health.put("components", Map.of(
                    "database", "UP",
                    "kafka", "UP"
            ));
            health.put("totalRecords", dataProcessingService.getTotalRecordsCount());

        } catch (Exception e) {
            health.put("status", "DOWN");
            health.put("error", e.getMessage());
        }

        return health;
    }

    private boolean isDatabaseHealthy() {
        try (Connection connection = dataSource.getConnection()) {
            return connection.isValid(5);
        } catch (Exception e) {
            return false;
        }
    }

    private boolean isKafkaHealthy() {
        try {
            kafkaTemplate.partitionsFor("__consumer_offsets");
            return true;
        } catch (Exception e) {
            return false;
        }
    }

    private Map<String, Object> checkDatabaseHealth() {
        Map<String, Object> dbHealth = new HashMap<>();
        try (Connection connection = dataSource.getConnection()) {
            dbHealth.put("status", "UP");
            dbHealth.put("database", connection.getMetaData().getDatabaseProductName());
            dbHealth.put("url", connection.getMetaData().getURL());
            dbHealth.put("validationQuery", "SELECT 1");
        } catch (Exception e) {
            dbHealth.put("status", "DOWN");
            dbHealth.put("error", e.getMessage());
        }
        return dbHealth;
    }

    private Map<String, Object> checkKafkaHealth() {
        Map<String, Object> kafkaHealth = new HashMap<>();
        try {
            int partitionCount = kafkaTemplate.partitionsFor("__consumer_offsets").size();
            kafkaHealth.put("status", "UP");
            kafkaHealth.put("partitions", partitionCount);
            kafkaHealth.put("bootstrapServers", "localhost:9092");
        } catch (Exception e) {
            kafkaHealth.put("status", "DOWN");
            kafkaHealth.put("error", e.getMessage());
        }
        return kafkaHealth;
    }

    private Map<String, Object> getApplicationMetrics() {
        Map<String, Object> metrics = new HashMap<>();
        metrics.put("totalRecords", dataProcessingService.getTotalRecordsCount());
        metrics.put("recentRecords24h", dataProcessingService.getRecentRecords(24).size());
        metrics.put("uptime", System.currentTimeMillis());
        return metrics;
    }
}
