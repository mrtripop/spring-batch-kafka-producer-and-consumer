package com.example.KafkaProducerConsumer.exception;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class CustomExceptionTest {

    @Test
    void testMessageProcessingException() {
        String message = "Test message processing error";
        MessageProcessingException exception = new MessageProcessingException(message);
        
        assertNotNull(exception);
        assertEquals(message, exception.getMessage());
        assertNull(exception.getCause());
    }

    @Test
    void testMessageProcessingExceptionWithCause() {
        String message = "Test message processing error";
        Throwable cause = new RuntimeException("Root cause");
        MessageProcessingException exception = new MessageProcessingException(message, cause);
        
        assertNotNull(exception);
        assertEquals(message, exception.getMessage());
        assertEquals(cause, exception.getCause());
    }

    @Test
    void testMessagePersistenceException() {
        String message = "Test message persistence error";
        MessagePersistenceException exception = new MessagePersistenceException(message);
        
        assertNotNull(exception);
        assertEquals(message, exception.getMessage());
        assertNull(exception.getCause());
    }

    @Test
    void testMessagePersistenceExceptionWithCause() {
        String message = "Test message persistence error";
        Throwable cause = new RuntimeException("Root cause");
        MessagePersistenceException exception = new MessagePersistenceException(message, cause);
        
        assertNotNull(exception);
        assertEquals(message, exception.getMessage());
        assertEquals(cause, exception.getCause());
    }

    @Test
    void testKafkaProcessingException() {
        String message = "Test Kafka processing error";
        KafkaProcessingException exception = new KafkaProcessingException(message);
        
        assertNotNull(exception);
        assertEquals(message, exception.getMessage());
        assertNull(exception.getCause());
    }

    @Test
    void testKafkaProcessingExceptionWithCause() {
        String message = "Test Kafka processing error";
        Throwable cause = new RuntimeException("Root cause");
        KafkaProcessingException exception = new KafkaProcessingException(message, cause);
        
        assertNotNull(exception);
        assertEquals(message, exception.getMessage());
        assertEquals(cause, exception.getCause());
    }
}