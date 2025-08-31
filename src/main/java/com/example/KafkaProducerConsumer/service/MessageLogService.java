package com.example.KafkaProducerConsumer.service;

import com.example.KafkaProducerConsumer.entity.MessageLog;
import com.example.KafkaProducerConsumer.exception.MessagePersistenceException;
import com.example.KafkaProducerConsumer.model.Message;
import com.example.KafkaProducerConsumer.repository.MessageLogRepository;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
@Slf4j
public class MessageLogService {
    
    private final MessageLogRepository messageLogRepository;
    
    // Circuit breaker for database operations
    private final CircuitBreaker databaseCircuitBreaker = CircuitBreaker.ofDefaults("messageLogDatabase");

    public Mono<MessageLog> saveMessageLog(Message message, String topicName) {
        return saveMessageLog(message, topicName, null, null);
    }
    
    public Mono<MessageLog> saveMessageLog(Message message, String topicName, Integer partition, Long offset) {
        MessageLog messageLog = new MessageLog(
                message.getId(),
                message.getContent(),
                message.getSender(),
                message.getTimestamp(),
                topicName
        );
        
        if (partition != null) {
            messageLog.setPartitionNumber(partition);
        }
        
        if (offset != null) {
            messageLog.setOffsetValue(offset);
        }
        
        return Mono.just(messageLog)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMap(log -> messageLogRepository.save(log))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
                        .filter(throwable -> !(throwable instanceof MessagePersistenceException)))
                .doOnSuccess(saved -> log.debug("Saved message log: {}", saved.getId()))
                .doOnError(error -> log.error("Error saving message log: {}", error.getMessage()))
                .onErrorMap(throwable -> new MessagePersistenceException("Failed to save message log", throwable));
    }
    
    public Flux<MessageLog> getRecentMessages(int limit) {
        return Mono.fromCallable(() -> databaseCircuitBreaker)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMapMany(cb -> messageLogRepository.findTop10ByOrderByTimestampDesc())
                .take(limit)
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .doOnNext(msg -> log.debug("Retrieved message: {}", msg.getMessageId()))
                .doOnError(error -> log.error("Error retrieving recent messages: {}", error.getMessage()))
                .onErrorResume(throwable -> {
                    log.error("Database circuit breaker is open or query failed: {}", throwable.getMessage());
                    return Flux.empty();
                });
    }
    
    public Flux<MessageLog> getMessagesBySender(String sender) {
        return Mono.fromCallable(() -> databaseCircuitBreaker)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMapMany(cb -> messageLogRepository.findBySenderOrderByTimestampDesc(sender))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .doOnError(error -> log.error("Error retrieving messages by sender: {}", error.getMessage()))
                .onErrorResume(throwable -> {
                    log.error("Database circuit breaker is open or query failed: {}", throwable.getMessage());
                    return Flux.empty();
                });
    }
    
    public Flux<MessageLog> getMessagesByTopic(String topicName) {
        return Mono.fromCallable(() -> databaseCircuitBreaker)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMapMany(cb -> messageLogRepository.findByTopicNameOrderByTimestampDesc(topicName))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .doOnError(error -> log.error("Error retrieving messages by topic: {}", error.getMessage()))
                .onErrorResume(throwable -> {
                    log.error("Database circuit breaker is open or query failed: {}", throwable.getMessage());
                    return Flux.empty();
                });
    }
    
    public Flux<MessageLog> searchMessages(String searchTerm) {
        return Mono.fromCallable(() -> databaseCircuitBreaker)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMapMany(cb -> messageLogRepository.searchByContent(searchTerm))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .doOnError(error -> log.error("Error searching messages: {}", error.getMessage()))
                .onErrorResume(throwable -> {
                    log.error("Database circuit breaker is open or search failed: {}", throwable.getMessage());
                    return Flux.empty();
                });
    }
    
    public Mono<Long> getMessageCountBySender(String sender) {
        return Mono.fromCallable(() -> databaseCircuitBreaker)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMap(cb -> messageLogRepository.countBySender(sender))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .doOnError(error -> log.error("Error counting messages by sender: {}", error.getMessage()))
                .onErrorResume(throwable -> {
                    log.error("Database circuit breaker is open or count failed: {}", throwable.getMessage());
                    return Mono.just(0L);
                });
    }
    
    public Mono<Long> getMessageCountByTopic(String topicName) {
        return Mono.fromCallable(() -> databaseCircuitBreaker)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMap(cb -> messageLogRepository.countByTopicName(topicName))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .doOnError(error -> log.error("Error counting messages by topic: {}", error.getMessage()))
                .onErrorResume(throwable -> {
                    log.error("Database circuit breaker is open or count failed: {}", throwable.getMessage());
                    return Mono.just(0L);
                });
    }
    
    public Flux<MessageLog> getMessagesInTimeRange(LocalDateTime startTime, int limit) {
        return Mono.fromCallable(() -> databaseCircuitBreaker)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMapMany(cb -> messageLogRepository.findRecentMessages(startTime))
                .take(limit)
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .doOnError(error -> log.error("Error retrieving messages in time range: {}", error.getMessage()))
                .onErrorResume(throwable -> {
                    log.error("Database circuit breaker is open or query failed: {}", throwable.getMessage());
                    return Flux.empty();
                });
    }
    
    public Mono<Void> cleanupOldMessages(LocalDateTime cutoffTime) {
        return Mono.fromCallable(() -> databaseCircuitBreaker)
                .transform(CircuitBreakerOperator.of(databaseCircuitBreaker))
                .flatMap(cb -> messageLogRepository.deleteByTimestampBefore(cutoffTime))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1)))
                .doOnSuccess(v -> log.info("Cleaned up old messages before: {}", cutoffTime))
                .doOnError(error -> log.error("Error cleaning up old messages: {}", error.getMessage()))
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