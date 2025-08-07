package com.example.kafka_service.repository;

import com.example.kafka_service.entity.DataRecord;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.LocalDateTime;
import java.util.List;

@Repository
public interface DataRecordRepository extends JpaRepository<DataRecord, Long> {

    // Find messages by topic, ordered by processing time
    List<DataRecord> findByTopicNameOrderByProcessedAtDesc(String topicName);

    // Find messages within a time range
    List<DataRecord> findByProcessedAtBetween(LocalDateTime start, LocalDateTime end);

    // Count messages by topic
    @Query("SELECT COUNT(d) FROM DataRecord d WHERE d.topicName = :topicName")
    Long countByTopicName(@Param("topicName") String topicName);

    // Get recent messages (for health checks and monitoring)
    @Query("SELECT d FROM DataRecord d WHERE d.processedAt >= :since ORDER BY d.processedAt DESC")
    List<DataRecord> findRecentRecords(@Param("since") LocalDateTime since);
}
