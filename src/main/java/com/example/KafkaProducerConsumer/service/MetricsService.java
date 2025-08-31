package com.example.KafkaProducerConsumer.service;

import com.example.KafkaProducerConsumer.entity.AppMetrics;
import com.example.KafkaProducerConsumer.exception.MessagePersistenceException;
import com.example.KafkaProducerConsumer.repository.AppMetricsRepository;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.math.BigDecimal;
import java.time.Duration;
import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
@Slf4j
public class MetricsService {
    
    private final AppMetricsRepository appMetricsRepository;
    
    // Circuit breaker for database operations
    private final CircuitBreaker databaseCircuitBreaker = CircuitBreaker.ofDefaults("metricsDatabase");
    
    public Mono<AppMetrics> recordMetric(String metricName, BigDecimal value, String metricType) {
        return recordMetric(metricName, value, metricType, null);
    }
    
    public Mono<AppMetrics> recordMetric(String metricName, BigDecimal value, String metricType, String tags) {
        AppMetrics metric = new AppMetrics(metricName, value, metricType, tags);
        
        return Mono.just(metric)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMap(appMetricsRepository::save)
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
                        .filter(throwable -> !(throwable instanceof MessagePersistenceException)))
                .doOnSuccess(saved -> log.debug("Recorded metric: {} = {}", metricName, value))
                .doOnError(error -> log.error("Error recording metric: {}", error.getMessage()))
                .onErrorMap(throwable -> new MessagePersistenceException("Failed to record metric", throwable));
    }
    
    public Mono<Void> recordCounter(String metricName) {
        return recordCounter(metricName, 1);
    }
    
    public Mono<Void> recordCounter(String metricName, int increment) {
        return recordMetric(metricName, BigDecimal.valueOf(increment), "COUNTER")
                .then()
                .onErrorResume(throwable -> {
                    log.error("Failed to record counter metric: {}", throwable.getMessage());
                    return Mono.empty();
                });
    }
    
    public Mono<Void> recordGauge(String metricName, double value) {
        return recordMetric(metricName, BigDecimal.valueOf(value), "GAUGE")
                .then()
                .onErrorResume(throwable -> {
                    log.error("Failed to record gauge metric: {}", throwable.getMessage());
                    return Mono.empty();
                });
    }
    
    public Flux<AppMetrics> getMetricsByName(String metricName) {
        return Mono.fromCallable(() -> databaseCircuitBreaker)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMapMany(cb -> appMetricsRepository.findByMetricNameOrderByRecordedAtDesc(metricName))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .doOnError(error -> log.error("Error retrieving metrics by name: {}", error.getMessage()))
                .onErrorResume(throwable -> {
                    log.error("Database circuit breaker is open or query failed: {}", throwable.getMessage());
                    return Flux.empty();
                });
    }
    
    public Flux<AppMetrics> getMetricsSince(LocalDateTime startTime) {
        return Mono.fromCallable(() -> databaseCircuitBreaker)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMapMany(cb -> appMetricsRepository.findMetricsSince(startTime))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .doOnError(error -> log.error("Error retrieving metrics since: {}", error.getMessage()))
                .onErrorResume(throwable -> {
                    log.error("Database circuit breaker is open or query failed: {}", throwable.getMessage());
                    return Flux.empty();
                });
    }
    
    public Mono<Long> getMetricCount(String metricName) {
        return Mono.fromCallable(() -> databaseCircuitBreaker)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMap(cb -> appMetricsRepository.countByMetricName(metricName))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .doOnError(error -> log.error("Error counting metrics: {}", error.getMessage()))
                .onErrorResume(throwable -> {
                    log.error("Database circuit breaker is open or count failed: {}", throwable.getMessage());
                    return Mono.just(0L);
                });
    }
    
    public Mono<Void> cleanupOldMetrics(LocalDateTime cutoffTime) {
        return Mono.fromCallable(() -> databaseCircuitBreaker)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMap(cb -> appMetricsRepository.deleteByRecordedAtBefore(cutoffTime))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .doOnSuccess(v -> log.info("Cleaned up old metrics before: {}", cutoffTime))
                .doOnError(error -> log.error("Error cleaning up old metrics: {}", error.getMessage()))
                .onErrorResume(throwable -> {
                    log.error("Database circuit breaker is open or cleanup failed: {}", throwable.getMessage());
                    return Mono.empty();
                });
    }
    
    // Expose circuit breaker metrics
    public CircuitBreaker getDatabaseCircuitBreaker() {
        return databaseCircuitBreaker;
    }
}