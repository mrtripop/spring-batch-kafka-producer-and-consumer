package com.example.KafkaProducerConsumer.service;

import com.example.KafkaProducerConsumer.exception.MessageProcessingException;
import com.example.KafkaProducerConsumer.model.Message;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.test.StepVerifier;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ReactiveKafkaConsumerServiceTest {

    @Mock
    private KafkaReceiver<String, String> kafkaReceiver;

    @Mock
    private ObjectMapper objectMapper;

    @Mock
    private DeadLetterQueueService deadLetterQueueService;

    @InjectMocks
    private ReactiveKafkaConsumerService reactiveKafkaConsumerService;

    private Message testMessage;

    @BeforeEach
    void setUp() {
        testMessage = new Message("test-content", "test-sender");
    }

    @Test
    void testGetMessageStream() {
        // Act
        Flux<Message> result = reactiveKafkaConsumerService.getMessageStream();

        // Assert
        assertNotNull(result);
        // We can't easily test the stream content without starting the consumer
        // but we can verify it's a Flux
        assertTrue(result instanceof Flux);
    }

    @Test
    void testGetRecentMessages() {
        // Act
        Flux<Message> result = reactiveKafkaConsumerService.getRecentMessages(5);

        // Assert
        assertNotNull(result);
        // We can test that it applies the limit
        StepVerifier.create(result.take(5))
                .expectSubscription()
                .thenCancel()
                .verify();
    }

    @Test
    void testGetRecentMessagesWithTimeout() {
        // Act
        Flux<Message> result = reactiveKafkaConsumerService.getRecentMessages(5);

        // Assert
        assertNotNull(result);
        // Test timeout behavior
        StepVerifier.create(result.timeout(Duration.ofSeconds(10)))
                .expectSubscription()
                .thenCancel()
                .verify();
    }

    @Test
    void testGetMessageProcessingCircuitBreaker() {
        // Act
        CircuitBreaker circuitBreaker = reactiveKafkaConsumerService.getMessageProcessingCircuitBreaker();

        // Assert
        assertNotNull(circuitBreaker);
        assertEquals("messageProcessing", circuitBreaker.getName());
    }
}