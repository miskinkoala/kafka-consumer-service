package com.example.kafka_service;

import com.example.kafka_service.repository.DataRecordRepository;
import com.example.kafka_service.service.DataProcessingService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.ApplicationContext;
import org.springframework.test.context.ActiveProfiles;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@ActiveProfiles("test")
@Testcontainers  // ADD THIS: Enables Testcontainers for this test class
class KafkaServiceApplicationTests {

	// ADD THIS: Creates a PostgreSQL container for testing
	@Container
	@ServiceConnection
	static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15")
			.withDatabaseName("testdb")
			.withUsername("test")
			.withPassword("test");

	@Autowired
	private ApplicationContext applicationContext;

	@Autowired
	private DataRecordRepository dataRecordRepository;

	@Autowired
	private DataProcessingService dataProcessingService;

	@Test
	void contextLoads() {
		// Verify Spring context loads successfully
		assertThat(applicationContext).isNotNull();
	}

	@Test
	void beansAreCreated() {
		// Verify essential beans are created
		assertThat(dataRecordRepository).isNotNull();
		assertThat(dataProcessingService).isNotNull();
	}

}
