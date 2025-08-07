package com.example.kafka_service;

import com.example.kafka_service.model.KafkaMessage;
import com.example.kafka_service.repository.DataRecordRepository;
import com.example.kafka_service.service.KafkaConsumerService;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;
import org.springframework.test.context.ActiveProfiles;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@ActiveProfiles("test")
@Testcontainers
class KafkaIntegrationTest {

    private static final Logger logger = LoggerFactory.getLogger(KafkaIntegrationTest.class);

    @Container
    static KafkaContainer kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.4.0"));

    @Container
    @ServiceConnection
    static PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15")
            .withDatabaseName("testdb")
            .withUsername("test")
            .withPassword("test");

    @Autowired
    private TestRestTemplate restTemplate;

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @Autowired
    private DataRecordRepository dataRecordRepository;

    @Autowired
    private KafkaConsumerService kafkaConsumerService;

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
        registry.add("spring.datasource.url", postgres::getJdbcUrl);
        registry.add("spring.datasource.username", postgres::getUsername);
        registry.add("spring.datasource.password", postgres::getPassword);

        // 🎯 ErrorHandlingDeserializer test konfigürasyonu
        registry.add("spring.kafka.consumer.key-deserializer",
                () -> "org.springframework.kafka.support.serializer.ErrorHandlingDeserializer");
        registry.add("spring.kafka.consumer.value-deserializer",
                () -> "org.springframework.kafka.support.serializer.ErrorHandlingDeserializer");
        registry.add("spring.kafka.consumer.properties.spring.deserializer.key.delegate.class",
                () -> "org.apache.kafka.common.serialization.StringDeserializer");
        registry.add("spring.kafka.consumer.properties.spring.deserializer.value.delegate.class",
                () -> "org.springframework.kafka.support.serializer.JsonDeserializer");
        registry.add("spring.kafka.consumer.properties.spring.json.value.default.type",
                () -> "com.example.kafka_service.model.KafkaMessage");
        registry.add("spring.kafka.consumer.properties.spring.json.trusted.packages",
                () -> "com.example.kafka_service.model");
        registry.add("spring.kafka.consumer.properties.spring.json.use.type.info.headers",
                () -> "false");

        // Test için batch size'ı 1 yap
        registry.add("app.database.batch-size", () -> "1");
        registry.add("app.kafka.topic", () -> "data-events");
        registry.add("app.kafka.dead-letter-topic", () -> "data-events-dlt");
    }

    @Test
    void shouldConsumeMessageAndStoreInDatabase() throws Exception {
        // Given
        String messageKey = "test-key-1";
        Map<String, Object> data = new HashMap<>();
        data.put("field1", "value1");
        data.put("field2", 123);

        KafkaMessage message = new KafkaMessage("msg-1", data, "test-source", "TEST_EVENT");

        // When
        kafkaTemplate.send("data-events", messageKey, message).get();

        // Then
        await().atMost(10, TimeUnit.SECONDS)
                .untilAsserted(() -> {
                    assertThat(dataRecordRepository.count()).isGreaterThan(0);
                });
    }

    @Test
    void healthEndpointShouldReturnUp() {
        // When
        var response = restTemplate.getForEntity("/health", Map.class);

        // Then
        assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();
        assertThat(response.getBody()).containsKey("status");
        assertThat(response.getBody().get("status")).isEqualTo("UP");
    }

    @Test
    @DisplayName("Should handle corrupted JSON message gracefully")
    void testHandleCorruptedJsonMessage() throws Exception {
        logger.info("🧪 Testing corrupted JSON message handling...");

        // Given - hatalı JSON formatında raw string gönder
        String corruptedJson = "{\"id\": invalid_value, \"data\": null, \"timestamp\": \"not-a-date\"}";

        // When - raw string olarak gönder (JSON parsing hatası oluşturmak için)
        kafkaTemplate.send("data-events", "corrupted-key", corruptedJson);

        // Then - Consumer'ın çalışmaya devam ettiğini kontrol et (isHealthy olmadan)
        Thread.sleep(5000); // 5 saniye bekle

        logger.info("✅ Consumer remained stable after corrupted message");

        // Health endpoint'in çalıştığını kontrol et
        var response = restTemplate.getForEntity("/health", Map.class);
        assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();
    }

    @Test
    @DisplayName("Should process normal message after corrupted message")
    void testNormalMessageAfterCorruptedMessage() throws Exception {
        logger.info("🧪 Testing normal message processing after corrupted message...");

        // Given - önce hatalı raw string gönder
        String invalidJson = "{invalid: json_without_quotes, field: }";
        kafkaTemplate.send("data-events", "invalid-key", invalidJson);

        // Kısa süre bekle
        Thread.sleep(3000);

        // Then - sonra geçerli KafkaMessage objesi gönder
        Map<String, Object> validData = new HashMap<>();
        validData.put("field1", "value_after_error");
        validData.put("field2", 456);

        KafkaMessage validMessage = new KafkaMessage(
                "valid-after-corrupted",
                validData,
                "test-source",
                "RECOVERY_TEST"
        );

        // When - geçerli mesajı gönder
        kafkaTemplate.send("data-events", "recovery-key", validMessage).get();

        // Then - normal mesajın işlendiğini kontrol et
        await().atMost(Duration.ofSeconds(15))
                .untilAsserted(() -> {
                    assertThat(dataRecordRepository.count()).isGreaterThan(0);
                });

        logger.info("✅ Normal message processed successfully after corrupted message");
    }

    @Test
    @DisplayName("Should handle type mismatch gracefully")
    void testTypeErrorHandling() throws Exception {
        logger.info("🧪 Testing type mismatch error handling...");

        // Given - yanlış type ile mesaj gönder (Integer instead of KafkaMessage)
        Integer wrongTypeMessage = 12345;

        // When
        kafkaTemplate.send("data-events", "type-error-key", wrongTypeMessage);

        // Then - Consumer'ın stabil kaldığını kontrol et
        Thread.sleep(5000);

        logger.info("✅ Consumer handled type mismatch gracefully");

        // Health endpoint'in çalıştığını doğrula
        var response = restTemplate.getForEntity("/health", Map.class);
        assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();
    }

    @Test
    @DisplayName("Should handle malformed JSON structure")
    void testMalformedJsonStructure() throws Exception {
        logger.info("🧪 Testing malformed JSON structure handling...");

        // Given - farklı türde hatalı JSON raw string'leri
        String[] malformedJsons = {
                "{\"id\": \"test\", \"data\": {unclosed_object",  // Unclosed object
                "[\"id\": \"test\"]",                              // Array instead of object
                "\"just_a_string\"",                              // Plain string
                "{\"id\": \"test\", \"data\": undefined}",        // Undefined value
                "{\"id\": 123, \"data\": {\"nested\": function(){}}}" // Function in JSON
        };

        // When - her hatalı JSON raw string'ini gönder
        for (int i = 0; i < malformedJsons.length; i++) {
            String malformedJson = malformedJsons[i];
            String key = "malformed-key-" + i;

            logger.info("🚨 Sending malformed JSON {}: {}", i + 1, malformedJson);
            kafkaTemplate.send("data-events", key, malformedJson);

            // Kısa bekleme
            Thread.sleep(1000);
        }

        // Then - Consumer'ın tüm hatalı mesajlardan sonra stabil kaldığını kontrol et
        Thread.sleep(10000); // 10 saniye bekle

        logger.info("✅ Consumer remained stable after all malformed JSON messages");

        // Health endpoint'in çalıştığını doğrula
        var response = restTemplate.getForEntity("/health", Map.class);
        assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();
    }

    @Test
    @DisplayName("Should handle mixed valid and invalid messages")
    void testMixedValidInvalidMessages() throws Exception {
        logger.info("🧪 Testing mixed valid and invalid messages...");

        // Database'i temizle
        dataRecordRepository.deleteAll();

        // Given - karışık geçerli ve geçersiz mesajlar
        // 1. Geçerli KafkaMessage objesi
        Map<String, Object> validData1 = new HashMap<>();
        validData1.put("field1", "valid_value_1");
        validData1.put("field2", 100);
        KafkaMessage validMessage1 = new KafkaMessage("valid-1", validData1, "test", "VALID_EVENT");

        // 2. Geçersiz raw string
        String invalidMessage = "{\"id\": broken, \"data\": null}";

        // 3. Başka geçerli KafkaMessage objesi
        Map<String, Object> validData2 = new HashMap<>();
        validData2.put("field1", "valid_value_2");
        validData2.put("field2", 200);
        KafkaMessage validMessage2 = new KafkaMessage("valid-2", validData2, "test", "VALID_EVENT");

        // When - mesajları sırayla gönder
        kafkaTemplate.send("data-events", "key-1", validMessage1).get();
        Thread.sleep(2000);

        kafkaTemplate.send("data-events", "key-invalid", invalidMessage); // Raw string
        Thread.sleep(2000);

        kafkaTemplate.send("data-events", "key-2", validMessage2).get();

        // Then - sadece geçerli mesajların işlendiğini kontrol et
        await().atMost(Duration.ofSeconds(25))
                .untilAsserted(() -> {
                    long recordCount = dataRecordRepository.count();
                    logger.info("📊 Current record count: {}", recordCount);
                    assertThat(recordCount).isEqualTo(2); // Sadece 2 geçerli mesaj
                });

        logger.info("✅ Mixed valid/invalid messages handled correctly");

        // System'in stabil olduğunu doğrula
        var response = restTemplate.getForEntity("/health", Map.class);
        assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();
    }

    @Test
    @DisplayName("Should handle empty and null messages")
    void testEmptyAndNullMessages() throws Exception {
        logger.info("🧪 Testing empty and null message handling...");

        // Given - boş ve null raw string'ler
        String emptyJson = "{}";
        String nullJson = "null";
        String emptyString = "";

        // When - farklı türde boş raw string'leri gönder
        kafkaTemplate.send("data-events", "empty-key", emptyJson);
        Thread.sleep(1000);

        kafkaTemplate.send("data-events", "null-key", nullJson);
        Thread.sleep(1000);

        kafkaTemplate.send("data-events", "empty-string-key", emptyString);
        Thread.sleep(1000);

        // Then - Consumer'ın stabil kaldığını kontrol et
        Thread.sleep(5000);

        logger.info("✅ Consumer handled empty and null messages gracefully");

        // Health endpoint'in çalıştığını doğrula
        var response = restTemplate.getForEntity("/health", Map.class);
        assertThat(response.getStatusCode().is2xxSuccessful()).isTrue();
    }
}
