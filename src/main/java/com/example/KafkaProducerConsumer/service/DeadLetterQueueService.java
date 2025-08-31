package com.example.KafkaProducerConsumer.service;

import com.example.KafkaProducerConsumer.entity.MessageLog;
import com.example.KafkaProducerConsumer.exception.MessageProcessingException;
import com.example.KafkaProducerConsumer.model.Message;
import com.example.KafkaProducerConsumer.repository.MessageLogRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;

import java.time.LocalDateTime;

@Service
@RequiredArgsConstructor
@Slf4j
public class DeadLetterQueueService {

    private final KafkaSender<String, String> kafkaSender;
    private final MessageLogRepository messageLogRepository;
    
    @Value("${reactive.kafka.dlq.topic.name:dead-letter-queue}")
    private String dlqTopicName;

    /**
     * Send a failed message to the Dead Letter Queue
     */
    public Mono<Void> sendToDLQ(Message message, String originalTopic, String errorMessage) {
        return Mono.fromRunnable(() -> {
                    log.warn("Sending message to DLQ. Original topic: {}, Error: {}", originalTopic, errorMessage);
                })
                .then(saveFailedMessage(message, originalTopic, errorMessage))
                .then(sendToKafkaDLQ(message, errorMessage))
                .onErrorResume(error -> {
                    log.error("Failed to process DLQ for message: {}", message.getId(), error);
                    return Mono.empty();
                });
    }

    /**
     * Save failed message details to database for analysis
     */
    private Mono<Void> saveFailedMessage(Message message, String originalTopic, String errorMessage) {
        MessageLog failedMessageLog = new MessageLog(
                message.getId(),
                message.getContent(),
                message.getSender(),
                message.getTimestamp(),
                originalTopic + "-failed"
        );
        failedMessageLog.setCreatedAt(LocalDateTime.now());
        failedMessageLog.setUpdatedAt(LocalDateTime.now());
        
        // Add error information as part of the content or in a separate field if needed
        String errorContent = String.format("FAILED MESSAGE - Original Content: %s, Error: %s", 
                message.getContent(), errorMessage);
        failedMessageLog.setContent(errorContent);
        
        return messageLogRepository.save(failedMessageLog)
                .doOnSuccess(saved -> log.info("Saved failed message to database: {}", saved.getId()))
                .then()
                .onErrorResume(error -> {
                    log.error("Failed to save failed message to database: {}", message.getId(), error);
                    return Mono.empty();
                });
    }

    /**
     * Send the failed message to Kafka DLQ topic
     */
    private Mono<Void> sendToKafkaDLQ(Message message, String errorMessage) {
        String dlqMessageContent = String.format(
                "DLQ Message - Original ID: %s, Content: %s, Sender: %s, Error: %s, Timestamp: %s",
                message.getId(),
                message.getContent(),
                message.getSender(),
                errorMessage,
                message.getTimestamp()
        );

        org.apache.kafka.clients.producer.ProducerRecord<String, String> record = 
                new org.apache.kafka.clients.producer.ProducerRecord<>(dlqTopicName, dlqMessageContent);
        
        SenderRecord<String, String, String> senderRecord = SenderRecord.create(record, dlqMessageContent);

        return kafkaSender.send(Mono.just(senderRecord))
                .next()
                .doOnSuccess(result -> log.info("Message sent to DLQ topic: {} with offset: {}", 
                        result.recordMetadata().topic(), 
                        result.recordMetadata().offset()))
                .then()
                .onErrorResume(error -> {
                    log.error("Failed to send message to Kafka DLQ: {}", message.getId(), error);
                    return Mono.empty();
                });
    }
}