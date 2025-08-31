package com.example.KafkaProducerConsumer.controller;

import com.example.KafkaProducerConsumer.entity.AppMetrics;
import com.example.KafkaProducerConsumer.entity.MessageLog;
import com.example.KafkaProducerConsumer.service.MessageLogService;
import com.example.KafkaProducerConsumer.service.MetricsService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.context.annotation.Primary;
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.SpringExtension;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.math.BigDecimal;
import java.time.LocalDateTime;
import java.util.Map;

import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.reset;
import static org.mockito.Mockito.when;

@ExtendWith(SpringExtension.class)
@WebFluxTest(controllers = DatabaseController.class)
@TestPropertySource(properties = {
        "reactive.kafka.topic.name=reactive-messages",
        "spring.security.user.name=admin",
        "spring.security.user.password=admin"
})
@Import(DatabaseControllerTest.TestConfig.class)
class DatabaseControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @Autowired
    private MessageLogService messageLogService;

    @Autowired
    private MetricsService metricsService;

    @TestConfiguration
    @EnableWebFluxSecurity
    static class TestConfig {
        @Bean
        @Primary
        public MessageLogService messageLogService() {
            return mock(MessageLogService.class);
        }

        @Bean
        @Primary
        public MetricsService metricsService() {
            return mock(MetricsService.class);
        }

        @Bean
        public SecurityWebFilterChain securityWebFilterChain(ServerHttpSecurity http) {
            return http
                    .authorizeExchange(exchanges -> exchanges.anyExchange().permitAll())
                    .csrf(ServerHttpSecurity.CsrfSpec::disable)
                    .build();
        }
    }

    @BeforeEach
    void setup() {
        // Reset the mocks before each test to ensure test isolation
        reset(messageLogService, metricsService);
    }

    @Test
    void testGetRecentMessagesSuccess() {
        // Arrange
        MessageLog messageLog = new MessageLog("msg-id", "Test content", "Test sender",
                LocalDateTime.now(), "test-topic");
        when(messageLogService.getRecentMessages(20))
                .thenReturn(Flux.just(messageLog));

        // Act & Assert
        webTestClient.get()
                .uri("/api/database/messages/recent")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void testGetRecentMessagesWithLimit() {
        // Arrange
        MessageLog messageLog = new MessageLog("msg-id", "Test content", "Test sender",
                LocalDateTime.now(), "test-topic");
        when(messageLogService.getRecentMessages(10))
                .thenReturn(Flux.just(messageLog));

        // Act & Assert
        webTestClient.get()
                .uri("/api/database/messages/recent?limit=10")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void testGetRecentMessagesWithInvalidLimit() {
        // Act & Assert
        webTestClient.get()
                .uri("/api/database/messages/recent?limit=0")
                .exchange()
                .expectStatus().is5xxServerError();

        webTestClient.get()
                .uri("/api/database/messages/recent?limit=101")
                .exchange()
                .expectStatus().is5xxServerError();
    }

    @Test
    void testGetMessagesBySenderSuccess() {
        // Arrange
        MessageLog messageLog = new MessageLog("msg-id", "Test content", "Test sender",
                LocalDateTime.now(), "test-topic");
        when(messageLogService.getMessagesBySender("Test sender"))
                .thenReturn(Flux.just(messageLog));

        // Act & Assert
        webTestClient.get()
                .uri("/api/database/messages/sender/Test sender")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void testGetMessagesByTopicSuccess() {
        // Arrange
        MessageLog messageLog = new MessageLog("msg-id", "Test content", "Test sender",
                LocalDateTime.now(), "test-topic");
        when(messageLogService.getMessagesByTopic("test-topic"))
                .thenReturn(Flux.just(messageLog));

        // Act & Assert
        webTestClient.get()
                .uri("/api/database/messages/topic/test-topic")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void testSearchMessagesSuccess() {
        // Arrange
        MessageLog messageLog = new MessageLog("msg-id", "Test content", "Test sender",
                LocalDateTime.now(), "test-topic");
        when(messageLogService.searchMessages("test"))
                .thenReturn(Flux.just(messageLog));

        // Act & Assert
        webTestClient.get()
                .uri("/api/database/messages/search?query=test")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void testGetMessageCountBySenderSuccess() {
        // Arrange
        when(messageLogService.getMessageCountBySender("Test sender"))
                .thenReturn(Mono.just(5L));

        // Act & Assert
        webTestClient.get()
                .uri("/api/database/messages/count/sender/Test sender")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(response -> {
                    org.assertj.core.api.Assertions.assertThat(response.get("sender")).isEqualTo("Test sender");
                    org.assertj.core.api.Assertions.assertThat(response.get("messageCount")).isEqualTo(5);
                });
    }

    @Test
    void testGetMessageCountByTopicSuccess() {
        // Arrange
        when(messageLogService.getMessageCountByTopic("test-topic"))
                .thenReturn(Mono.just(3L));

        // Act & Assert
        webTestClient.get()
                .uri("/api/database/messages/count/topic/test-topic")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(response -> {
                    org.assertj.core.api.Assertions.assertThat(response.get("topicName")).isEqualTo("test-topic");
                    org.assertj.core.api.Assertions.assertThat(response.get("messageCount")).isEqualTo(3);
                });
    }

    @Test
    void testGetMessagesInTimeRangeSuccess() {
        // Arrange
        MessageLog messageLog = new MessageLog("msg-id", "Test content", "Test sender",
                LocalDateTime.now(), "test-topic");
        when(messageLogService.getMessagesInTimeRange(any(LocalDateTime.class), anyInt()))
                .thenReturn(Flux.just(messageLog));

        // Act & Assert
        webTestClient.get()
                .uri("/api/database/messages/time-range?startTime=2023-01-01T00:00:00&limit=50")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void testGetMetricsByNameSuccess() {
        // Arrange
        AppMetrics appMetrics = new AppMetrics("test.metric", BigDecimal.valueOf(100.5), "GAUGE");
        when(metricsService.getMetricsByName("test.metric"))
                .thenReturn(Flux.just(appMetrics));

        // Act & Assert
        webTestClient.get()
                .uri("/api/database/metrics/test.metric")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void testGetMetricsSinceSuccess() {
        // Arrange
        AppMetrics appMetrics = new AppMetrics("test.metric", BigDecimal.valueOf(100.5), "GAUGE");
        when(metricsService.getMetricsSince(any(LocalDateTime.class)))
                .thenReturn(Flux.just(appMetrics));

        // Act & Assert
        webTestClient.get()
                .uri("/api/database/metrics/since?startTime=2023-01-01T00:00:00")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void testGetMetricCountSuccess() {
        // Arrange
        when(metricsService.getMetricCount("test.metric"))
                .thenReturn(Mono.just(10L));

        // Act & Assert
        webTestClient.get()
                .uri("/api/database/metrics/test.metric/count")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(response -> {
                    org.assertj.core.api.Assertions.assertThat(response.get("metricName")).isEqualTo("test.metric");
                    org.assertj.core.api.Assertions.assertThat(response.get("count")).isEqualTo(10);
                });
    }

    @Test
    void testCleanupOldMessagesSuccess() {
        // Arrange
        when(messageLogService.cleanupOldMessages(any(LocalDateTime.class)))
                .thenReturn(Mono.empty());

        // Act & Assert
        webTestClient.delete()
                .uri("/api/database/messages/cleanup?cutoffTime=2023-01-01T00:00:00")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(response -> {
                    org.assertj.core.api.Assertions.assertThat(response.get("status")).isEqualTo("success");
                });
    }

    @Test
    void testCleanupOldMetricsSuccess() {
        // Arrange
        when(metricsService.cleanupOldMetrics(any(LocalDateTime.class)))
                .thenReturn(Mono.empty());

        // Act & Assert
        webTestClient.delete()
                .uri("/api/database/metrics/cleanup?cutoffTime=2023-01-01T00:00:00")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(response -> {
                    org.assertj.core.api.Assertions.assertThat(response.get("status")).isEqualTo("success");
                });
    }

    @Test
    void testGetDatabaseStatsSuccess() {
        // Arrange
        when(messageLogService.getMessageCountByTopic("reactive-messages"))
                .thenReturn(Mono.just(100L));
        when(metricsService.getMetricCount("messages.sent"))
                .thenReturn(Mono.just(50L));
        when(metricsService.getMetricCount("messages.consumed"))
                .thenReturn(Mono.just(45L));

        // Act & Assert
        webTestClient.get()
                .uri("/api/database/stats")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(response -> {
                    org.assertj.core.api.Assertions.assertThat(response.get("totalMessages")).isEqualTo(100);
                    org.assertj.core.api.Assertions.assertThat(response.get("messagesSent")).isEqualTo(50);
                    org.assertj.core.api.Assertions.assertThat(response.get("messagesConsumed")).isEqualTo(45);
                });
    }
}