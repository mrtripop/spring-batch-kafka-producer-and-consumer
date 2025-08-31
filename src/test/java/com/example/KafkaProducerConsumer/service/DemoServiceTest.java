package com.example.KafkaProducerConsumer.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.InjectMocks;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.lang.reflect.Field;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.*;

@ExtendWith(MockitoExtension.class)
class DemoServiceTest {

    @Mock
    private ReactiveKafkaProducerService producerService;

    @Mock
    private MetricsService metricsService;

    @InjectMocks
    private DemoService demoService;

    @BeforeEach
    void setUp() throws Exception {
        // Reset the message counter to 0 for each test
        Field counterField = DemoService.class.getDeclaredField("messageCounter");
        counterField.setAccessible(true);
        AtomicInteger counter = (AtomicInteger) counterField.get(demoService);
        counter.set(0);
        
        // Mock the recordCounter method to return Mono.empty()
        when(metricsService.recordCounter(anyString())).thenReturn(Mono.empty());
    }

    @Test
    void testOnApplicationReady() {
        // Arrange
        ApplicationReadyEvent event = mock(ApplicationReadyEvent.class);
        when(producerService.sendSimpleMessage(anyString(), anyString()))
                .thenReturn(Mono.just("welcome-message-id"));
        when(metricsService.recordCounter("application.startup"))
                .thenReturn(Mono.empty());
        when(metricsService.recordCounter("messages.sent"))
                .thenReturn(Mono.empty());

        // Act
        demoService.onApplicationReady();

        // Assert
        // We can't easily verify the logging, but we can verify the producer service was called
        verify(producerService, times(1)).sendSimpleMessage(
                "Welcome! Reactive Kafka Producer/Consumer is now running.", 
                "System"
        );
    }

    @Test
    void testSendWelcomeMessageSuccess() {
        // Arrange
        when(producerService.sendSimpleMessage(anyString(), anyString()))
                .thenReturn(Mono.just("welcome-message-id"));
        when(metricsService.recordCounter("application.startup"))
                .thenReturn(Mono.empty());
        when(metricsService.recordCounter("messages.sent"))
                .thenReturn(Mono.empty());

        // Act
        demoService.onApplicationReady(); // This will call sendWelcomeMessage

        // Assert
        verify(producerService, times(1)).sendSimpleMessage(
                "Welcome! Reactive Kafka Producer/Consumer is now running.", 
                "System"
        );
    }

    @Test
    void testSendWelcomeMessageError() {
        // Arrange
        when(producerService.sendSimpleMessage(anyString(), anyString()))
                .thenReturn(Mono.error(new RuntimeException("Kafka error")));
        when(metricsService.recordCounter("application.startup"))
                .thenReturn(Mono.empty());
        when(metricsService.recordCounter("messages.send.failed"))
                .thenReturn(Mono.empty());

        // Act
        demoService.onApplicationReady(); // This will call sendWelcomeMessage

        // Assert
        verify(producerService, times(1)).sendSimpleMessage(
                "Welcome! Reactive Kafka Producer/Consumer is now running.", 
                "System"
        );
    }

    @Test
    void testSendDemoMessageSuccess() {
        // Arrange
        when(producerService.sendSimpleMessage(anyString(), anyString()))
                .thenReturn(Mono.just("demo-message-id"));

        // Act
        demoService.sendDemoMessage();

        // Assert
        verify(producerService, times(1)).sendSimpleMessage(anyString(), anyString());
        // Verify that metrics service was called to record the counter
        verify(metricsService, times(1)).recordCounter("messages.sent");
    }

    @Test
    void testSendDemoMessageError() {
        // Arrange
        when(producerService.sendSimpleMessage(anyString(), anyString()))
                .thenReturn(Mono.error(new RuntimeException("Kafka error")));

        // Act
        demoService.sendDemoMessage();

        // Assert
        verify(producerService, times(1)).sendSimpleMessage(anyString(), anyString());
        // Verify that metrics service was called to record the counter even on error
        verify(metricsService, times(1)).recordCounter("messages.send.failed");
    }

    @Test
    void testSendDemoMessageIncrementsCounter() throws Exception {
        // Arrange
        when(producerService.sendSimpleMessage(anyString(), anyString()))
                .thenReturn(Mono.just("demo-message-id"));

        // Act
        demoService.sendDemoMessage(); // First call
        demoService.sendDemoMessage(); // Second call

        // Assert
        // We can verify that the producer was called twice
        verify(producerService, times(2)).sendSimpleMessage(anyString(), anyString());
        
        // Check that the counter was incremented by accessing the field
        Field counterField = DemoService.class.getDeclaredField("messageCounter");
        counterField.setAccessible(true);
        AtomicInteger counter = (AtomicInteger) counterField.get(demoService);
        
        // The counter should be 2 after two calls
        assertEquals(2, counter.get());
    }

    @Test
    void testSendDemoMessageWithDifferentMessages() {
        // Arrange
        when(producerService.sendSimpleMessage(anyString(), anyString()))
                .thenReturn(Mono.just("demo-message-id"));

        // Act
        demoService.sendDemoMessage();

        // Assert
        verify(producerService, times(1)).sendSimpleMessage(anyString(), anyString());
        // Verify the message contains the demo prefix and counter
        verify(producerService).sendSimpleMessage(contains("[Demo #1]"), anyString());
    }
}