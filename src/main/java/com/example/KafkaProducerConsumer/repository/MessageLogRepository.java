package com.example.KafkaProducerConsumer.repository;

import com.example.KafkaProducerConsumer.entity.MessageLog;
import org.springframework.data.mongodb.repository.Query;
import org.springframework.data.mongodb.repository.ReactiveMongoRepository;
import org.springframework.stereotype.Repository;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;

@Repository
public interface MessageLogRepository extends ReactiveMongoRepository<MessageLog, String> {
    
    Flux<MessageLog> findBySenderOrderByTimestampDesc(String sender);
    
    Flux<MessageLog> findByTopicNameOrderByTimestampDesc(String topicName);
    
    @Query("{ 'timestamp': { $gte: ?0 } }")
    Flux<MessageLog> findRecentMessages(LocalDateTime startTime);
    
    Flux<MessageLog> findTop10ByOrderByTimestampDesc();
    
    Mono<Long> countBySender(String sender);
    
    Mono<Long> countByTopicName(String topicName);
    
    @Query("{ 'content': { $regex: ?0, $options: 'i' } }")
    Flux<MessageLog> searchByContent(String searchTerm);
    
    @Query(value = "{ 'timestamp': { $lt: ?0 } }", delete = true)
    Mono<Void> deleteByTimestampBefore(LocalDateTime cutoffTime);
}