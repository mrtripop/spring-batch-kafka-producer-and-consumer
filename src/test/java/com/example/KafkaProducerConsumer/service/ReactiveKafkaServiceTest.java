package com.example.KafkaProducerConsumer.service;

import com.example.KafkaProducerConsumer.model.Message;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.TestPropertySource;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
@TestPropertySource(properties = {
        "spring.kafka.bootstrap-servers=localhost:9092",
        "reactive.kafka.topic.name=test-topic",
        "reactive.kafka.consumer.concurrency=1"
})
class ReactiveKafkaServiceTest {

    @Test
    void testMessageCreation() {
        Message message = new Message("Test content", "TestSender");
        
        assertNotNull(message.getId());
        assertEquals("Test content", message.getContent());
        assertEquals("TestSender", message.getSender());
        assertNotNull(message.getTimestamp());
    }

    @Test
    void testMessageWithAllFields() {
        Message message = new Message();
        message.setContent("Test message");
        message.setSender("Test sender");
        
        assertNotNull(message);
        assertEquals("Test message", message.getContent());
        assertEquals("Test sender", message.getSender());
    }

    @Test
    void testMessageWithAllArgsConstructor() {
        String id = "test-id";
        String content = "Test content";
        String sender = "Test sender";
        java.time.LocalDateTime timestamp = java.time.LocalDateTime.now();
        
        Message message = new Message(id, content, sender, timestamp);
        
        assertEquals(id, message.getId());
        assertEquals(content, message.getContent());
        assertEquals(sender, message.getSender());
        assertEquals(timestamp, message.getTimestamp());
    }

    @Test
    void testMessageEquality() {
        String id = "test-id";
        String content = "Test content";
        String sender = "Test sender";
        java.time.LocalDateTime timestamp = java.time.LocalDateTime.now();
        
        Message message1 = new Message(id, content, sender, timestamp);
        Message message2 = new Message(id, content, sender, timestamp);
        
        assertEquals(message1, message2);
        assertEquals(message1.hashCode(), message2.hashCode());
    }

    @Test
    void testMessageToString() {
        Message message = new Message("test-id", "Test content", "Test sender", java.time.LocalDateTime.now());
        
        String toString = message.toString();
        assertNotNull(toString);
        assertTrue(toString.contains("test-id"));
        assertTrue(toString.contains("Test content"));
        assertTrue(toString.contains("Test sender"));
    }
}