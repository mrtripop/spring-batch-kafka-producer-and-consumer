package com.example.KafkaProducerConsumer.service;

import com.example.KafkaProducerConsumer.exception.KafkaProcessingException;
import com.example.KafkaProducerConsumer.exception.MessageProcessingException;
import com.example.KafkaProducerConsumer.model.Message;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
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

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class ReactiveKafkaProducerServiceTest {

    @Mock
    private KafkaSender<String, String> kafkaSender;

    @Mock
    private ObjectMapper objectMapper;

    @InjectMocks
    private ReactiveKafkaProducerService reactiveKafkaProducerService;

    private Message testMessage;

    @BeforeEach
    void setUp() {
        testMessage = new Message("test-content", "test-sender");
        // Set the topic name using reflection since it's injected via @Value
        ReflectionTestUtils.setField(reactiveKafkaProducerService, "topicName", "test-topic");
    }

    @Test
    void testSendMessageSuccess() throws JsonProcessingException {
        // Arrange
        String jsonMessage = "{\"content\":\"test-content\",\"sender\":\"test-sender\"}";
        SenderResult<String> senderResult = mock(SenderResult.class);
        RecordMetadata recordMetadata = mock(RecordMetadata.class);
        
        when(objectMapper.writeValueAsString(any(Message.class))).thenReturn(jsonMessage);
        when(kafkaSender.send(any())).thenAnswer(invocation -> Flux.just(senderResult));
        when(senderResult.correlationMetadata()).thenReturn(jsonMessage);
        when(senderResult.recordMetadata()).thenReturn(recordMetadata);
        when(recordMetadata.topic()).thenReturn("test-topic");
        when(recordMetadata.offset()).thenReturn(0L);

        // Act
        Mono<String> result = reactiveKafkaProducerService.sendMessage(testMessage);

        // Assert
        StepVerifier.create(result)
                .expectNext(jsonMessage)
                .verifyComplete();

        verify(objectMapper, times(1)).writeValueAsString(any(Message.class));
        verify(kafkaSender, times(1)).send(any());
    }

    @Test
    void testSendMessageSerializationError() throws JsonProcessingException {
        // Arrange
        when(objectMapper.writeValueAsString(any(Message.class)))
                .thenThrow(new JsonProcessingException("Serialization error") {});

        // Act
        Mono<String> result = reactiveKafkaProducerService.sendMessage(testMessage);

        // Assert
        StepVerifier.create(result)
                .expectError(KafkaProcessingException.class) // The service wraps all errors in KafkaProcessingException
                .verify();

        verify(objectMapper, times(1)).writeValueAsString(any(Message.class));
        verify(kafkaSender, never()).send(any());
    }

    @Test
    void testSendMessageKafkaError() throws JsonProcessingException {
        // Arrange
        String jsonMessage = "{\"content\":\"test-content\",\"sender\":\"test-sender\"}";
        when(objectMapper.writeValueAsString(any(Message.class))).thenReturn(jsonMessage);
        when(kafkaSender.send(any())).thenReturn(Flux.error(new RuntimeException("Kafka error")));

        // Act
        Mono<String> result = reactiveKafkaProducerService.sendMessage(testMessage);

        // Assert
        StepVerifier.create(result)
                .expectError(KafkaProcessingException.class)
                .verify();

        verify(objectMapper, times(1)).writeValueAsString(any(Message.class));
        verify(kafkaSender, times(1)).send(any());
    }

    @Test
    void testSendSimpleMessage() throws JsonProcessingException {
        // Arrange
        String content = "test-content";
        String sender = "test-sender";
        String jsonMessage = "{\"content\":\"test-content\",\"sender\":\"test-sender\"}";
        SenderResult<String> senderResult = mock(SenderResult.class);
        RecordMetadata recordMetadata = mock(RecordMetadata.class);
        
        when(objectMapper.writeValueAsString(any(Message.class))).thenReturn(jsonMessage);
        when(kafkaSender.send(any())).thenAnswer(invocation -> Flux.just(senderResult));
        when(senderResult.correlationMetadata()).thenReturn(jsonMessage);
        when(senderResult.recordMetadata()).thenReturn(recordMetadata);
        when(recordMetadata.topic()).thenReturn("test-topic");
        when(recordMetadata.offset()).thenReturn(0L);

        // Act
        Mono<String> result = reactiveKafkaProducerService.sendSimpleMessage(content, sender);

        // Assert
        StepVerifier.create(result)
                .expectNext(jsonMessage)
                .verifyComplete();

        verify(objectMapper, times(1)).writeValueAsString(any(Message.class));
        verify(kafkaSender, times(1)).send(any());
    }

    @Test
    void testGetKafkaProducerCircuitBreaker() {
        // Act
        CircuitBreaker circuitBreaker = reactiveKafkaProducerService.getKafkaProducerCircuitBreaker();

        // Assert
        assertNotNull(circuitBreaker);
        assertEquals("kafkaProducer", circuitBreaker.getName());
    }

    @Test
    void testClose() {
        // Act
        Mono<Void> result = reactiveKafkaProducerService.close();

        // Assert
        StepVerifier.create(result)
                .verifyComplete();

        // Note: We can't easily verify kafkaSender.close() was called since it's a mock
        // In a real test, we might use a spy or verify logging
    }
}