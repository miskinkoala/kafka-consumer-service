package com.example.kafka_service.controller;

import com.example.kafka_service.entity.DataRecord;
import com.example.kafka_service.service.DataProcessingService;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/info")
public class InfoController {

    private final DataProcessingService dataProcessingService;

    @Value("${spring.application.name}")
    private String applicationName;

    @Value("${app.kafka.topic}")
    private String kafkaTopic;

    @Value("${spring.kafka.bootstrap-servers}")
    private String kafkaBootstrapServers;

    public InfoController(DataProcessingService dataProcessingService) {
        this.dataProcessingService = dataProcessingService;
    }

    @GetMapping
    public ResponseEntity<Map<String, Object>> getInfo() {
        Map<String, Object> info = new HashMap<>();

        // Application information
        info.put("application", applicationName);
        info.put("version", "1.0.0");
        info.put("timestamp", LocalDateTime.now());

        // Configuration information
        Map<String, Object> config = new HashMap<>();
        config.put("kafkaTopic", kafkaTopic);
        config.put("kafkaBootstrapServers", kafkaBootstrapServers);
        info.put("configuration", config);

        // Statistics
        Map<String, Object> stats = new HashMap<>();
        stats.put("totalRecords", dataProcessingService.getTotalRecordsCount());
        stats.put("recentRecords24h", dataProcessingService.getRecentRecords(24).size());
        info.put("statistics", stats);

        return ResponseEntity.ok(info);
    }

    @GetMapping("/stats")
    public ResponseEntity<Map<String, Object>> getStatistics() {
        Map<String, Object> stats = new HashMap<>();
        stats.put("totalRecords", dataProcessingService.getTotalRecordsCount());
        stats.put("recentRecords1h", dataProcessingService.getRecentRecords(1).size());
        stats.put("recentRecords24h", dataProcessingService.getRecentRecords(24).size());
        stats.put("timestamp", LocalDateTime.now());

        return ResponseEntity.ok(stats);
    }

    @GetMapping("/recent")
    public ResponseEntity<List<DataRecord>> getRecentRecords(
            @RequestParam(defaultValue = "24") int hours) {
        List<DataRecord> records = dataProcessingService.getRecentRecords(hours);
        return ResponseEntity.ok(records);
    }
}
