package com.example.KafkaProducerConsumer.model;

import org.junit.jupiter.api.Test;
import java.time.LocalDateTime;
import static org.junit.jupiter.api.Assertions.*;

class MessageTest {

    @Test
    void testMessageNoArgsConstructor() {
        Message message = new Message();
        
        assertNotNull(message);
        assertNull(message.getId());
        assertNull(message.getContent());
        assertNull(message.getSender());
        assertNull(message.getTimestamp());
    }

    @Test
    void testMessageAllArgsConstructor() {
        String id = "test-id";
        String content = "Test content";
        String sender = "Test sender";
        LocalDateTime timestamp = LocalDateTime.now();
        
        Message message = new Message(id, content, sender, timestamp);
        
        assertNotNull(message);
        assertEquals(id, message.getId());
        assertEquals(content, message.getContent());
        assertEquals(sender, message.getSender());
        assertEquals(timestamp, message.getTimestamp());
    }

    @Test
    void testMessageConstructorWithContentAndSender() {
        String content = "Test content";
        String sender = "Test sender";
        
        Message message = new Message(content, sender);
        
        assertNotNull(message);
        assertNotNull(message.getId());
        assertEquals(content, message.getContent());
        assertEquals(sender, message.getSender());
        assertNotNull(message.getTimestamp());
    }

    @Test
    void testMessageSettersAndGetters() {
        Message message = new Message();
        
        String id = "test-id";
        String content = "Test content";
        String sender = "Test sender";
        LocalDateTime timestamp = LocalDateTime.now();
        
        message.setId(id);
        message.setContent(content);
        message.setSender(sender);
        message.setTimestamp(timestamp);
        
        assertEquals(id, message.getId());
        assertEquals(content, message.getContent());
        assertEquals(sender, message.getSender());
        assertEquals(timestamp, message.getTimestamp());
    }

    @Test
    void testMessageEqualsAndHashCode() {
        String id = "test-id";
        String content = "Test content";
        String sender = "Test sender";
        LocalDateTime timestamp = LocalDateTime.now();
        
        Message message1 = new Message(id, content, sender, timestamp);
        Message message2 = new Message(id, content, sender, timestamp);
        
        assertEquals(message1, message2);
        assertEquals(message1.hashCode(), message2.hashCode());
    }

    @Test
    void testMessageToString() {
        Message message = new Message("test-id", "Test content", "Test sender", LocalDateTime.now());
        
        String toString = message.toString();
        assertNotNull(toString);
        assertTrue(toString.contains("test-id"));
        assertTrue(toString.contains("Test content"));
        assertTrue(toString.contains("Test sender"));
    }
}