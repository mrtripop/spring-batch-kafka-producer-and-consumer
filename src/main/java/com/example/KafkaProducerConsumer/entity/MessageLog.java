package com.example.KafkaProducerConsumer.entity;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.time.LocalDateTime;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Document(collection = "message_logs") // MongoDB collection - auto-created!
public class MessageLog {
    
    @Id
    private String id; // MongoDB uses String IDs
    
    private String messageId;
    private String content;
    private String sender;
    private LocalDateTime timestamp;
    private String topicName;
    private Integer partitionNumber;
    private Long offsetValue;
    private LocalDateTime createdAt;
    private LocalDateTime updatedAt;
    
    public MessageLog(String messageId, String content, String sender, LocalDateTime timestamp, String topicName) {
        this.messageId = messageId;
        this.content = content;
        this.sender = sender;
        this.timestamp = timestamp;
        this.topicName = topicName;
        this.createdAt = LocalDateTime.now();
        this.updatedAt = LocalDateTime.now();
    }
}