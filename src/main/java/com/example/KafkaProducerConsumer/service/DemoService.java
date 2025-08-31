package com.example.KafkaProducerConsumer.service;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.Arrays;
import java.util.List;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;

@Service
@RequiredArgsConstructor
@Slf4j
public class DemoService {

    private final ReactiveKafkaProducerService producerService;
    private final MetricsService metricsService;
    private final AtomicInteger messageCounter = new AtomicInteger(0);
    private final Random random = new Random();

    private final List<String> sampleMessages = Arrays.asList(
            "Hello from reactive Kafka!",
            "Processing order #12345",
            "User logged in successfully",
            "Payment processed",
            "Inventory updated",
            "Email notification sent",
            "Cache invalidated",
            "Backup completed"
    );

    private final List<String> sampleSenders = Arrays.asList(
            "OrderService",
            "UserService", 
            "PaymentService",
            "InventoryService",
            "NotificationService",
            "CacheService",
            "BackupService"
    );

    @EventListener(ApplicationReadyEvent.class)
    public void onApplicationReady() {
        log.info("Application started! Reactive Kafka Producer/Consumer is ready.");
        log.info("Available endpoints:");
        log.info("  POST /api/kafka/send - Send a simple message");
        log.info("  POST /api/kafka/send-message - Send a complete message");
        log.info("  GET /api/kafka/messages/stream - Stream messages in real-time");
        log.info("  GET /api/kafka/messages/recent?limit=10 - Get recent messages");
        log.info("  GET /api/kafka/health - Health check");
        
        // Record application startup metric
        metricsService.recordCounter("application.startup").subscribe();
        
        // Send a welcome message
        sendWelcomeMessage();
    }

    private void sendWelcomeMessage() {
        producerService.sendSimpleMessage(
                "Welcome! Reactive Kafka Producer/Consumer is now running.", 
                "System"
        ).subscribe(
                result -> {
                    log.info("Welcome message sent successfully");
                    metricsService.recordCounter("messages.sent").subscribe();
                },
                error -> {
                    log.error("Failed to send welcome message: {}", error.getMessage());
                    metricsService.recordCounter("messages.send.failed").subscribe();
                }
        );
    }

    @Scheduled(fixedRate = 30000) // Send a demo message every 30 seconds
    public void sendDemoMessage() {
        String message = sampleMessages.get(random.nextInt(sampleMessages.size()));
        String sender = sampleSenders.get(random.nextInt(sampleSenders.size()));
        int count = messageCounter.incrementAndGet();
        
        String formattedMessage = String.format("[Demo #%d] %s", count, message);
        
        producerService.sendSimpleMessage(formattedMessage, sender)
                .subscribe(
                        result -> {
                            log.debug("Demo message sent: {}", formattedMessage);
                            metricsService.recordCounter("messages.sent").subscribe();
                        },
                        error -> {
                            log.error("Failed to send demo message: {}", error.getMessage());
                            metricsService.recordCounter("messages.send.failed").subscribe();
                        }
                );
    }
}