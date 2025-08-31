package com.example.KafkaProducerConsumer.service;

import com.example.KafkaProducerConsumer.entity.MessageLog;
import com.example.KafkaProducerConsumer.exception.MessagePersistenceException;
import com.example.KafkaProducerConsumer.model.Message;
import com.example.KafkaProducerConsumer.repository.MessageLogRepository;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class MessageLogServiceTest {

    @Mock
    private MessageLogRepository messageLogRepository;

    @InjectMocks
    private MessageLogService messageLogService;

    private Message testMessage;
    private MessageLog testMessageLog;

    @BeforeEach
    void setUp() {
        testMessage = new Message("test-content", "test-sender");
        testMessageLog = new MessageLog(
                testMessage.getId(),
                testMessage.getContent(),
                testMessage.getSender(),
                testMessage.getTimestamp(),
                "test-topic"
        );
        // Set circuit breaker to closed state to avoid retry mechanisms in tests
        CircuitBreaker circuitBreaker = messageLogService.getDatabaseCircuitBreaker();
        circuitBreaker.transitionToClosedState();
    }

    @Test
    void testSaveMessageLogSuccess() {
        // Arrange
        when(messageLogRepository.save(any(MessageLog.class))).thenReturn(Mono.just(testMessageLog));

        // Act
        Mono<MessageLog> result = messageLogService.saveMessageLog(testMessage, "test-topic");

        // Assert
        StepVerifier.create(result)
                .expectNext(testMessageLog)
                .verifyComplete();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).save(any(MessageLog.class));
    }

    @Test
    void testSaveMessageLogWithPartitionAndOffset() {
        // Arrange
        when(messageLogRepository.save(any(MessageLog.class))).thenReturn(Mono.just(testMessageLog));

        // Act
        Mono<MessageLog> result = messageLogService.saveMessageLog(testMessage, "test-topic", 1, 100L);

        // Assert
        StepVerifier.create(result)
                .expectNext(testMessageLog)
                .verifyComplete();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).save(any(MessageLog.class));
    }

    @Test
    void testSaveMessageLogError() {
        // Arrange
        when(messageLogRepository.save(any(MessageLog.class)))
                .thenReturn(Mono.error(new RuntimeException("Database error")));

        // Act
        Mono<MessageLog> result = messageLogService.saveMessageLog(testMessage, "test-topic");

        // Assert
        StepVerifier.create(result)
                .expectError(MessagePersistenceException.class)
                .verify();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).save(any(MessageLog.class));
    }

    @Test
    void testGetRecentMessagesSuccess() {
        // Arrange
        when(messageLogRepository.findTop10ByOrderByTimestampDesc()).thenReturn(Flux.just(testMessageLog));

        // Act
        Flux<MessageLog> result = messageLogService.getRecentMessages(5);

        // Assert
        StepVerifier.create(result)
                .expectNext(testMessageLog)
                .verifyComplete();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).findTop10ByOrderByTimestampDesc();
    }

    @Test
    void testGetRecentMessagesError() {
        // Arrange
        when(messageLogRepository.findTop10ByOrderByTimestampDesc())
                .thenReturn(Flux.error(new RuntimeException("Database error")));

        // Act
        Flux<MessageLog> result = messageLogService.getRecentMessages(5);

        // Assert
        StepVerifier.create(result)
                .verifyComplete(); // Should return empty flux on error

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).findTop10ByOrderByTimestampDesc();
    }

    @Test
    void testGetMessagesBySenderSuccess() {
        // Arrange
        when(messageLogRepository.findBySenderOrderByTimestampDesc(anyString()))
                .thenReturn(Flux.just(testMessageLog));

        // Act
        Flux<MessageLog> result = messageLogService.getMessagesBySender("test-sender");

        // Assert
        StepVerifier.create(result)
                .expectNext(testMessageLog)
                .verifyComplete();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).findBySenderOrderByTimestampDesc("test-sender");
    }

    @Test
    void testGetMessagesBySenderError() {
        // Arrange
        when(messageLogRepository.findBySenderOrderByTimestampDesc(anyString()))
                .thenReturn(Flux.error(new RuntimeException("Database error")));

        // Act
        Flux<MessageLog> result = messageLogService.getMessagesBySender("test-sender");

        // Assert
        StepVerifier.create(result)
                .verifyComplete(); // Should return empty flux on error

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).findBySenderOrderByTimestampDesc("test-sender");
    }

    @Test
    void testGetMessagesByTopicSuccess() {
        // Arrange
        when(messageLogRepository.findByTopicNameOrderByTimestampDesc(anyString()))
                .thenReturn(Flux.just(testMessageLog));

        // Act
        Flux<MessageLog> result = messageLogService.getMessagesByTopic("test-topic");

        // Assert
        StepVerifier.create(result)
                .expectNext(testMessageLog)
                .verifyComplete();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).findByTopicNameOrderByTimestampDesc("test-topic");
    }

    @Test
    void testGetMessagesByTopicError() {
        // Arrange
        when(messageLogRepository.findByTopicNameOrderByTimestampDesc(anyString()))
                .thenReturn(Flux.error(new RuntimeException("Database error")));

        // Act
        Flux<MessageLog> result = messageLogService.getMessagesByTopic("test-topic");

        // Assert
        StepVerifier.create(result)
                .verifyComplete(); // Should return empty flux on error

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).findByTopicNameOrderByTimestampDesc("test-topic");
    }

    @Test
    void testSearchMessagesSuccess() {
        // Arrange
        when(messageLogRepository.searchByContent(anyString()))
                .thenReturn(Flux.just(testMessageLog));

        // Act
        Flux<MessageLog> result = messageLogService.searchMessages("test");

        // Assert
        StepVerifier.create(result)
                .expectNext(testMessageLog)
                .verifyComplete();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).searchByContent("test");
    }

    @Test
    void testSearchMessagesError() {
        // Arrange
        when(messageLogRepository.searchByContent(anyString()))
                .thenReturn(Flux.error(new RuntimeException("Database error")));

        // Act
        Flux<MessageLog> result = messageLogService.searchMessages("test");

        // Assert
        StepVerifier.create(result)
                .verifyComplete(); // Should return empty flux on error

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).searchByContent("test");
    }

    @Test
    void testGetMessageCountBySenderSuccess() {
        // Arrange
        when(messageLogRepository.countBySender(anyString())).thenReturn(Mono.just(5L));

        // Act
        Mono<Long> result = messageLogService.getMessageCountBySender("test-sender");

        // Assert
        StepVerifier.create(result)
                .expectNext(5L)
                .verifyComplete();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).countBySender("test-sender");
    }

    @Test
    void testGetMessageCountBySenderError() {
        // Arrange
        when(messageLogRepository.countBySender(anyString()))
                .thenReturn(Mono.error(new RuntimeException("Database error")));

        // Act
        Mono<Long> result = messageLogService.getMessageCountBySender("test-sender");

        // Assert
        StepVerifier.create(result)
                .expectNext(0L) // Should return 0 on error
                .verifyComplete();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).countBySender("test-sender");
    }

    @Test
    void testGetMessageCountByTopicSuccess() {
        // Arrange
        when(messageLogRepository.countByTopicName(anyString())).thenReturn(Mono.just(3L));

        // Act
        Mono<Long> result = messageLogService.getMessageCountByTopic("test-topic");

        // Assert
        StepVerifier.create(result)
                .expectNext(3L)
                .verifyComplete();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).countByTopicName("test-topic");
    }

    @Test
    void testGetMessageCountByTopicError() {
        // Arrange
        when(messageLogRepository.countByTopicName(anyString()))
                .thenReturn(Mono.error(new RuntimeException("Database error")));

        // Act
        Mono<Long> result = messageLogService.getMessageCountByTopic("test-topic");

        // Assert
        StepVerifier.create(result)
                .expectNext(0L) // Should return 0 on error
                .verifyComplete();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).countByTopicName("test-topic");
    }

    @Test
    void testGetMessagesInTimeRangeSuccess() {
        // Arrange
        LocalDateTime startTime = LocalDateTime.now().minusDays(1);
        when(messageLogRepository.findRecentMessages(any(LocalDateTime.class)))
                .thenReturn(Flux.just(testMessageLog));

        // Act
        Flux<MessageLog> result = messageLogService.getMessagesInTimeRange(startTime, 10);

        // Assert
        StepVerifier.create(result)
                .expectNext(testMessageLog)
                .verifyComplete();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).findRecentMessages(startTime);
    }

    @Test
    void testGetMessagesInTimeRangeError() {
        // Arrange
        LocalDateTime startTime = LocalDateTime.now().minusDays(1);
        when(messageLogRepository.findRecentMessages(any(LocalDateTime.class)))
                .thenReturn(Flux.error(new RuntimeException("Database error")));

        // Act
        Flux<MessageLog> result = messageLogService.getMessagesInTimeRange(startTime, 10);

        // Assert
        StepVerifier.create(result)
                .verifyComplete(); // Should return empty flux on error

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).findRecentMessages(startTime);
    }

    @Test
    void testCleanupOldMessagesSuccess() {
        // Arrange
        LocalDateTime cutoffTime = LocalDateTime.now().minusDays(30);
        when(messageLogRepository.deleteByTimestampBefore(any(LocalDateTime.class)))
                .thenReturn(Mono.empty());

        // Act
        Mono<Void> result = messageLogService.cleanupOldMessages(cutoffTime);

        // Assert
        StepVerifier.create(result)
                .verifyComplete();

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).deleteByTimestampBefore(cutoffTime);
    }

    @Test
    void testCleanupOldMessagesError() {
        // Arrange
        LocalDateTime cutoffTime = LocalDateTime.now().minusDays(30);
        when(messageLogRepository.deleteByTimestampBefore(any(LocalDateTime.class)))
                .thenReturn(Mono.error(new RuntimeException("Database error")));

        // Act
        Mono<Void> result = messageLogService.cleanupOldMessages(cutoffTime);

        // Assert
        StepVerifier.create(result)
                .verifyComplete(); // Should complete even on error

        // Due to retry mechanism, we might have multiple calls, but we only care about the final result
        verify(messageLogRepository, atLeast(1)).deleteByTimestampBefore(cutoffTime);
    }

    @Test
    void testGetDatabaseCircuitBreaker() {
        // Act
        CircuitBreaker circuitBreaker = messageLogService.getDatabaseCircuitBreaker();

        // Assert
        assertNotNull(circuitBreaker);
        assertEquals("messageLogDatabase", circuitBreaker.getName());
    }
}