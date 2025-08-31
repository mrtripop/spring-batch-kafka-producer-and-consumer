package com.example.KafkaProducerConsumer.repository;

import com.example.KafkaProducerConsumer.entity.AppMetrics;
import org.springframework.data.mongodb.repository.Query;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;

@Repository
public interface AppMetricsRepository extends ReactiveMongoRepository<AppMetrics, String> {
    
    Flux<AppMetrics> findByMetricNameOrderByRecordedAtDesc(String metricName);
    
    Flux<AppMetrics> findByMetricTypeOrderByRecordedAtDesc(String metricType);
    
    @Query("{ 'recordedAt': { $gte: ?0 } }")
    Flux<AppMetrics> findMetricsSince(LocalDateTime startTime);
    
    @Query("{ 'metricName': ?0, 'recordedAt': { $gte: ?1 } }")
    Flux<AppMetrics> findMetricsByNameSince(String metricName, LocalDateTime startTime);
    
    Mono<Long> countByMetricName(String metricName);
    
    @Query(value = "{ 'recordedAt': { $lt: ?0 } }", delete = true)
    Mono<Void> deleteByRecordedAtBefore(LocalDateTime cutoffTime);
}