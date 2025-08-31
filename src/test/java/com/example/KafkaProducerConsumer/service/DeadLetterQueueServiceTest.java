package com.example.KafkaProducerConsumer.service;

import com.example.KafkaProducerConsumer.entity.MessageLog;
import com.example.KafkaProducerConsumer.model.Message;
import com.example.KafkaProducerConsumer.repository.MessageLogRepository;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.test.util.ReflectionTestUtils;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderResult;
import reactor.test.StepVerifier;

import java.time.LocalDateTime;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class DeadLetterQueueServiceTest {

    @Mock
    private KafkaSender<String, String> kafkaSender;

    @Mock
    private MessageLogRepository messageLogRepository;

    @InjectMocks
    private DeadLetterQueueService deadLetterQueueService;

    private Message testMessage;
    private String originalTopic;
    private String errorMessage;

    @BeforeEach
    void setUp() {
        testMessage = new Message("test-content", "test-sender");
        originalTopic = "test-topic";
        errorMessage = "Test error message";
        // Set the DLQ topic name using reflection since it's injected via @Value
        ReflectionTestUtils.setField(deadLetterQueueService, "dlqTopicName", "dead-letter-queue");
    }

    @Test
    void testSendToDLQ() {
        // Arrange
        when(messageLogRepository.save(any(MessageLog.class))).thenReturn(Mono.just(new MessageLog()));
        SenderResult<String> senderResult = mock(SenderResult.class);
        when(kafkaSender.send(any())).thenAnswer(invocation -> Flux.just(senderResult));

        // Act
        Mono<Void> result = deadLetterQueueService.sendToDLQ(testMessage, originalTopic, errorMessage);

        // Assert
        StepVerifier.create(result)
                .verifyComplete();

        // Verify interactions
        verify(messageLogRepository, times(1)).save(any(MessageLog.class));
        verify(kafkaSender, times(1)).send(any());
    }

    @Test
    void testSendToDLQWithRepositoryError() {
        // Arrange
        when(messageLogRepository.save(any(MessageLog.class))).thenReturn(Mono.error(new RuntimeException("DB error")));
        SenderResult<String> senderResult = mock(SenderResult.class);
        when(kafkaSender.send(any())).thenAnswer(invocation -> Flux.just(senderResult));

        // Act
        Mono<Void> result = deadLetterQueueService.sendToDLQ(testMessage, originalTopic, errorMessage);

        // Assert
        StepVerifier.create(result)
                .verifyComplete();

        // Verify interactions
        verify(messageLogRepository, times(1)).save(any(MessageLog.class));
        verify(kafkaSender, times(1)).send(any());
    }

    @Test
    void testSendToDLQWithKafkaError() {
        // Arrange
        when(messageLogRepository.save(any(MessageLog.class))).thenReturn(Mono.just(new MessageLog()));
        when(kafkaSender.send(any())).thenReturn(Flux.error(new RuntimeException("Kafka error")));

        // Act
        Mono<Void> result = deadLetterQueueService.sendToDLQ(testMessage, originalTopic, errorMessage);

        // Assert
        StepVerifier.create(result)
                .verifyComplete();

        // Verify interactions
        verify(messageLogRepository, times(1)).save(any(MessageLog.class));
        verify(kafkaSender, times(1)).send(any());
    }
}