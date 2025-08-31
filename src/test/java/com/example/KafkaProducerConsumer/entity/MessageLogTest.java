package com.example.KafkaProducerConsumer.entity;

import org.junit.jupiter.api.Test;
import java.time.LocalDateTime;
import static org.junit.jupiter.api.Assertions.*;

class MessageLogTest {

    @Test
    void testMessageLogNoArgsConstructor() {
        MessageLog messageLog = new MessageLog();
        
        assertNotNull(messageLog);
        assertNull(messageLog.getId());
        assertNull(messageLog.getMessageId());
        assertNull(messageLog.getContent());
        assertNull(messageLog.getSender());
        assertNull(messageLog.getTimestamp());
        assertNull(messageLog.getTopicName());
        assertNull(messageLog.getPartitionNumber());
        assertNull(messageLog.getOffsetValue());
        assertNull(messageLog.getCreatedAt());
        assertNull(messageLog.getUpdatedAt());
    }

    @Test
    void testMessageLogAllArgsConstructor() {
        String id = "test-id";
        String messageId = "message-id";
        String content = "Test content";
        String sender = "Test sender";
        LocalDateTime timestamp = LocalDateTime.now();
        String topicName = "test-topic";
        Integer partitionNumber = 1;
        Long offsetValue = 100L;
        LocalDateTime createdAt = LocalDateTime.now();
        LocalDateTime updatedAt = LocalDateTime.now();
        
        MessageLog messageLog = new MessageLog(id, messageId, content, sender, timestamp, 
                topicName, partitionNumber, offsetValue, createdAt, updatedAt);
        
        assertNotNull(messageLog);
        assertEquals(id, messageLog.getId());
        assertEquals(messageId, messageLog.getMessageId());
        assertEquals(content, messageLog.getContent());
        assertEquals(sender, messageLog.getSender());
        assertEquals(timestamp, messageLog.getTimestamp());
        assertEquals(topicName, messageLog.getTopicName());
        assertEquals(partitionNumber, messageLog.getPartitionNumber());
        assertEquals(offsetValue, messageLog.getOffsetValue());
        assertEquals(createdAt, messageLog.getCreatedAt());
        assertEquals(updatedAt, messageLog.getUpdatedAt());
    }

    @Test
    void testMessageLogConstructorWithRequiredFields() {
        String messageId = "message-id";
        String content = "Test content";
        String sender = "Test sender";
        LocalDateTime timestamp = LocalDateTime.now();
        String topicName = "test-topic";
        
        MessageLog messageLog = new MessageLog(messageId, content, sender, timestamp, topicName);
        
        assertNotNull(messageLog);
        assertEquals(messageId, messageLog.getMessageId());
        assertEquals(content, messageLog.getContent());
        assertEquals(sender, messageLog.getSender());
        assertEquals(timestamp, messageLog.getTimestamp());
        assertEquals(topicName, messageLog.getTopicName());
        assertNotNull(messageLog.getCreatedAt());
        assertNotNull(messageLog.getUpdatedAt());
    }

    @Test
    void testMessageLogSettersAndGetters() {
        MessageLog messageLog = new MessageLog();
        
        String id = "test-id";
        String messageId = "message-id";
        String content = "Test content";
        String sender = "Test sender";
        LocalDateTime timestamp = LocalDateTime.now();
        String topicName = "test-topic";
        Integer partitionNumber = 1;
        Long offsetValue = 100L;
        LocalDateTime createdAt = LocalDateTime.now();
        LocalDateTime updatedAt = LocalDateTime.now();
        
        messageLog.setId(id);
        messageLog.setMessageId(messageId);
        messageLog.setContent(content);
        messageLog.setSender(sender);
        messageLog.setTimestamp(timestamp);
        messageLog.setTopicName(topicName);
        messageLog.setPartitionNumber(partitionNumber);
        messageLog.setOffsetValue(offsetValue);
        messageLog.setCreatedAt(createdAt);
        messageLog.setUpdatedAt(updatedAt);
        
        assertEquals(id, messageLog.getId());
        assertEquals(messageId, messageLog.getMessageId());
        assertEquals(content, messageLog.getContent());
        assertEquals(sender, messageLog.getSender());
        assertEquals(timestamp, messageLog.getTimestamp());
        assertEquals(topicName, messageLog.getTopicName());
        assertEquals(partitionNumber, messageLog.getPartitionNumber());
        assertEquals(offsetValue, messageLog.getOffsetValue());
        assertEquals(createdAt, messageLog.getCreatedAt());
        assertEquals(updatedAt, messageLog.getUpdatedAt());
    }

    @Test
    void testMessageLogToString() {
        MessageLog messageLog = new MessageLog("message-id", "Test content", "Test sender", 
                LocalDateTime.now(), "test-topic");
        
        String toString = messageLog.toString();
        assertNotNull(toString);
        assertTrue(toString.contains("message-id"));
        assertTrue(toString.contains("Test content"));
        assertTrue(toString.contains("Test sender"));
    }
}