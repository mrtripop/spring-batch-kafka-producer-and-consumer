package com.example.KafkaProducerConsumer.service;

import com.example.KafkaProducerConsumer.entity.AppMetrics;
import com.example.KafkaProducerConsumer.exception.MessagePersistenceException;
import com.example.KafkaProducerConsumer.repository.AppMetricsRepository;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.math.BigDecimal;
import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class MetricsServiceTest {

    @Mock
    private AppMetricsRepository appMetricsRepository;

    @InjectMocks
    private MetricsService metricsService;

    private AppMetrics testMetrics;

    @BeforeEach
    void setUp() {
        testMetrics = new AppMetrics();
        testMetrics.setMetricName("test.metric");
        testMetrics.setMetricValue(BigDecimal.valueOf(100.5));
        testMetrics.setMetricType("GAUGE");
        testMetrics.setTags("{\"service\":\"test\"}");
        testMetrics.setRecordedAt(LocalDateTime.now());
    }

    @Test
    void testRecordMetricSuccess() {
        // Arrange
        when(appMetricsRepository.save(any(AppMetrics.class))).thenReturn(Mono.just(testMetrics));

        // Act
        Mono<AppMetrics> result = metricsService.recordMetric("test.metric", BigDecimal.valueOf(100.5), "GAUGE");

        // Assert
        StepVerifier.create(result)
                .expectNext(testMetrics)
                .verifyComplete();

        verify(appMetricsRepository, times(1)).save(any(AppMetrics.class));
    }

    @Test
    void testRecordMetricWithTagsSuccess() {
        // Arrange
        when(appMetricsRepository.save(any(AppMetrics.class))).thenReturn(Mono.just(testMetrics));

        // Act
        Mono<AppMetrics> result = metricsService.recordMetric("test.metric", BigDecimal.valueOf(100.5), "GAUGE", "{\"service\":\"test\"}");

        // Assert
        StepVerifier.create(result)
                .expectNext(testMetrics)
                .verifyComplete();

        verify(appMetricsRepository, times(1)).save(any(AppMetrics.class));
    }

    @Test
    void testRecordMetricError() {
        // Arrange
        when(appMetricsRepository.save(any(AppMetrics.class)))
                .thenReturn(Mono.error(new RuntimeException("Database error")));

        // Act
        Mono<AppMetrics> result = metricsService.recordMetric("test.metric", BigDecimal.valueOf(100.5), "GAUGE");

        // Assert
        StepVerifier.create(result)
                .expectError(MessagePersistenceException.class)
                .verify();

        verify(appMetricsRepository, atLeastOnce()).save(any(AppMetrics.class));
    }

    @Test
    void testRecordCounterSuccess() {
        // Arrange
        when(appMetricsRepository.save(any(AppMetrics.class))).thenReturn(Mono.just(testMetrics));

        // Act
        Mono<Void> result = metricsService.recordCounter("test.counter");

        // Assert
        StepVerifier.create(result)
                .verifyComplete();

        verify(appMetricsRepository, times(1)).save(any(AppMetrics.class));
    }

    @Test
    void testRecordCounterWithIncrementSuccess() {
        // Arrange
        when(appMetricsRepository.save(any(AppMetrics.class))).thenReturn(Mono.just(testMetrics));

        // Act
        Mono<Void> result = metricsService.recordCounter("test.counter", 5);

        // Assert
        StepVerifier.create(result)
                .verifyComplete();

        verify(appMetricsRepository, times(1)).save(any(AppMetrics.class));
    }

    @Test
    void testRecordGaugeSuccess() {
        // Arrange
        when(appMetricsRepository.save(any(AppMetrics.class))).thenReturn(Mono.just(testMetrics));

        // Act
        Mono<Void> result = metricsService.recordGauge("test.gauge", 75.5);

        // Assert
        StepVerifier.create(result)
                .verifyComplete();

        verify(appMetricsRepository, times(1)).save(any(AppMetrics.class));
    }

    @Test
    void testGetMetricsByNameSuccess() {
        // Arrange
        when(appMetricsRepository.findByMetricNameOrderByRecordedAtDesc(anyString()))
                .thenReturn(Flux.just(testMetrics));

        // Act
        Flux<AppMetrics> result = metricsService.getMetricsByName("test.metric");

        // Assert
        StepVerifier.create(result)
                .expectNext(testMetrics)
                .verifyComplete();

        verify(appMetricsRepository, times(1)).findByMetricNameOrderByRecordedAtDesc("test.metric");
    }

    @Test
    void testGetMetricsByNameError() {
        // Arrange
        when(appMetricsRepository.findByMetricNameOrderByRecordedAtDesc(anyString()))
                .thenReturn(Flux.error(new RuntimeException("Database error")));

        // Act
        Flux<AppMetrics> result = metricsService.getMetricsByName("test.metric");

        // Assert
        StepVerifier.create(result)
                .verifyComplete(); // Should return empty flux on error

        verify(appMetricsRepository, atLeastOnce()).findByMetricNameOrderByRecordedAtDesc("test.metric");
    }

    @Test
    void testGetMetricsSinceSuccess() {
        // Arrange
        LocalDateTime startTime = LocalDateTime.now().minusHours(1);
        when(appMetricsRepository.findMetricsSince(any(LocalDateTime.class)))
                .thenReturn(Flux.just(testMetrics));

        // Act
        Flux<AppMetrics> result = metricsService.getMetricsSince(startTime);

        // Assert
        StepVerifier.create(result)
                .expectNext(testMetrics)
                .verifyComplete();

        verify(appMetricsRepository, times(1)).findMetricsSince(startTime);
    }

    @Test
    void testGetMetricsSinceError() {
        // Arrange
        LocalDateTime startTime = LocalDateTime.now().minusHours(1);
        when(appMetricsRepository.findMetricsSince(any(LocalDateTime.class)))
                .thenReturn(Flux.error(new RuntimeException("Database error")));

        // Act
        Flux<AppMetrics> result = metricsService.getMetricsSince(startTime);

        // Assert
        StepVerifier.create(result)
                .verifyComplete(); // Should return empty flux on error

        verify(appMetricsRepository, atLeastOnce()).findMetricsSince(startTime);
    }

    @Test
    void testGetMetricCountSuccess() {
        // Arrange
        when(appMetricsRepository.countByMetricName(anyString())).thenReturn(Mono.just(10L));

        // Act
        Mono<Long> result = metricsService.getMetricCount("test.metric");

        // Assert
        StepVerifier.create(result)
                .expectNext(10L)
                .verifyComplete();

        verify(appMetricsRepository, times(1)).countByMetricName("test.metric");
    }

    @Test
    void testGetMetricCountError() {
        // Arrange
        when(appMetricsRepository.countByMetricName(anyString()))
                .thenReturn(Mono.error(new RuntimeException("Database error")));

        // Act
        Mono<Long> result = metricsService.getMetricCount("test.metric");

        // Assert
        StepVerifier.create(result)
                .expectNext(0L) // Should return 0 on error
                .verifyComplete();

        verify(appMetricsRepository, atLeastOnce()).countByMetricName("test.metric");
    }

    @Test
    void testCleanupOldMetricsSuccess() {
        // Arrange
        LocalDateTime cutoffTime = LocalDateTime.now().minusDays(30);
        when(appMetricsRepository.deleteByRecordedAtBefore(any(LocalDateTime.class)))
                .thenReturn(Mono.empty());

        // Act
        Mono<Void> result = metricsService.cleanupOldMetrics(cutoffTime);

        // Assert
        StepVerifier.create(result)
                .verifyComplete();

        verify(appMetricsRepository, times(1)).deleteByRecordedAtBefore(cutoffTime);
    }

    @Test
    void testCleanupOldMetricsError() {
        // Arrange
        LocalDateTime cutoffTime = LocalDateTime.now().minusDays(30);
        when(appMetricsRepository.deleteByRecordedAtBefore(any(LocalDateTime.class)))
                .thenReturn(Mono.error(new RuntimeException("Database error")));

        // Act
        Mono<Void> result = metricsService.cleanupOldMetrics(cutoffTime);

        // Assert
        StepVerifier.create(result)
                .verifyComplete(); // Should complete even on error

        verify(appMetricsRepository, atLeastOnce()).deleteByRecordedAtBefore(cutoffTime);
    }

    @Test
    void testGetDatabaseCircuitBreaker() {
        // Act
        CircuitBreaker circuitBreaker = metricsService.getDatabaseCircuitBreaker();

        // Assert
        assertNotNull(circuitBreaker);
        assertEquals("metricsDatabase", circuitBreaker.getName());
    }
}