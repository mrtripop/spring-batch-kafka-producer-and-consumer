package com.example.KafkaProducerConsumer.controller;

import com.example.KafkaProducerConsumer.entity.AppMetrics;
import com.example.KafkaProducerConsumer.entity.MessageLog;
import com.example.KafkaProducerConsumer.service.MessageLogService;
import com.example.KafkaProducerConsumer.service.MetricsService;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.LocalDateTime;
import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/database")
@RequiredArgsConstructor
@Slf4j
@Validated
public class DatabaseController {

    private final MessageLogService messageLogService;
    private final MetricsService metricsService;

    // Message Log Endpoints
    @GetMapping("/messages/recent")
    public Mono<ResponseEntity<Flux<MessageLog>>> getRecentMessages(
            @RequestParam(defaultValue = "20") 
            @Min(value = 1, message = "Limit must be at least 1") 
            @Max(value = 100, message = "Limit must be at most 100") int limit) {
        log.info("Fetching {} recent messages from database", limit);
        Flux<MessageLog> messages = messageLogService.getRecentMessages(limit);
        return Mono.just(ResponseEntity.ok(messages));
    }

    @GetMapping("/messages/sender/{sender}")
    public Mono<ResponseEntity<Flux<MessageLog>>> getMessagesBySender(
            @PathVariable 
            @NotBlank(message = "Sender cannot be blank") String sender) {
        log.info("Fetching messages by sender: {}", sender);
        Flux<MessageLog> messages = messageLogService.getMessagesBySender(sender);
        return Mono.just(ResponseEntity.ok(messages));
    }

    @GetMapping("/messages/topic/{topicName}")
    public Mono<ResponseEntity<Flux<MessageLog>>> getMessagesByTopic(
            @PathVariable 
            @NotBlank(message = "Topic name cannot be blank") String topicName) {
        log.info("Fetching messages by topic: {}", topicName);
        Flux<MessageLog> messages = messageLogService.getMessagesByTopic(topicName);
        return Mono.just(ResponseEntity.ok(messages));
    }

    @GetMapping("/messages/search")
    public Mono<ResponseEntity<Flux<MessageLog>>> searchMessages(
            @RequestParam 
            @NotBlank(message = "Query cannot be blank") String query) {
        log.info("Searching messages with query: {}", query);
        Flux<MessageLog> messages = messageLogService.searchMessages(query);
        return Mono.just(ResponseEntity.ok(messages));
    }

    @GetMapping("/messages/count/sender/{sender}")
    public Mono<ResponseEntity<Map<String, Object>>> getMessageCountBySender(
            @PathVariable 
            @NotBlank(message = "Sender cannot be blank") String sender) {
        return messageLogService.getMessageCountBySender(sender)
                .map(count -> {
                    Map<String, Object> response = new HashMap<>();
                    response.put("sender", sender);
                    response.put("messageCount", count);
                    return ResponseEntity.ok(response);
                })
                .onErrorReturn(ResponseEntity.status(500).body(Map.of(
                        "error", "Failed to retrieve message count"
                )));
    }

    @GetMapping("/messages/count/topic/{topicName}")
    public Mono<ResponseEntity<Map<String, Object>>> getMessageCountByTopic(
            @PathVariable 
            @NotBlank(message = "Topic name cannot be blank") String topicName) {
        return messageLogService.getMessageCountByTopic(topicName)
                .map(count -> {
                    Map<String, Object> response = new HashMap<>();
                    response.put("topicName", topicName);
                    response.put("messageCount", count);
                    return ResponseEntity.ok(response);
                })
                .onErrorReturn(ResponseEntity.status(500).body(Map.of(
                        "error", "Failed to retrieve message count"
                )));
    }

    @GetMapping("/messages/time-range")
    public Mono<ResponseEntity<Flux<MessageLog>>> getMessagesInTimeRange(
            @RequestParam 
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) 
            @NotNull(message = "Start time is required") LocalDateTime startTime,
            @RequestParam(defaultValue = "50") 
            @Min(value = 1, message = "Limit must be at least 1") 
            @Max(value = 200, message = "Limit must be at most 200") int limit) {
        log.info("Fetching messages since: {} with limit: {}", startTime, limit);
        Flux<MessageLog> messages = messageLogService.getMessagesInTimeRange(startTime, limit);
        return Mono.just(ResponseEntity.ok(messages));
    }

    // Metrics Endpoints
    @GetMapping("/metrics/{metricName}")
    public Mono<ResponseEntity<Flux<AppMetrics>>> getMetricsByName(
            @PathVariable 
            @NotBlank(message = "Metric name cannot be blank") String metricName) {
        log.info("Fetching metrics for: {}", metricName);
        Flux<AppMetrics> metrics = metricsService.getMetricsByName(metricName);
        return Mono.just(ResponseEntity.ok(metrics));
    }

    @GetMapping("/metrics/since")
    public Mono<ResponseEntity<Flux<AppMetrics>>> getMetricsSince(
            @RequestParam 
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) 
            @NotNull(message = "Start time is required") LocalDateTime startTime) {
        log.info("Fetching metrics since: {}", startTime);
        Flux<AppMetrics> metrics = metricsService.getMetricsSince(startTime);
        return Mono.just(ResponseEntity.ok(metrics));
    }

    @GetMapping("/metrics/{metricName}/count")
    public Mono<ResponseEntity<Map<String, Object>>> getMetricCount(
            @PathVariable 
            @NotBlank(message = "Metric name cannot be blank") String metricName) {
        return metricsService.getMetricCount(metricName)
                .map(count -> {
                    Map<String, Object> response = new HashMap<>();
                    response.put("metricName", metricName);
                    response.put("count", count);
                    return ResponseEntity.ok(response);
                })
                .onErrorReturn(ResponseEntity.status(500).body(Map.of(
                        "error", "Failed to retrieve metric count"
                )));
    }

    // Admin/Maintenance Endpoints
    @DeleteMapping("/messages/cleanup")
    public Mono<ResponseEntity<Map<String, Object>>> cleanupOldMessages(
            @RequestParam 
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) 
            @NotNull(message = "Cutoff time is required") LocalDateTime cutoffTime) {
        log.info("Cleaning up messages older than: {}", cutoffTime);
        return messageLogService.cleanupOldMessages(cutoffTime)
                .then(Mono.fromCallable(() -> {
                    Map<String, Object> response = new HashMap<>();
                    response.put("status", "success");
                    response.put("message", "Cleanup completed");
                    response.put("cutoffTime", cutoffTime);
                    return ResponseEntity.ok(response);
                }))
                .onErrorReturn(ResponseEntity.status(500).body(Map.of(
                        "status", "error",
                        "message", "Failed to complete cleanup"
                )));
    }

    @DeleteMapping("/metrics/cleanup")
    public Mono<ResponseEntity<Map<String, Object>>> cleanupOldMetrics(
            @RequestParam 
            @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) 
            @NotNull(message = "Cutoff time is required") LocalDateTime cutoffTime) {
        log.info("Cleaning up metrics older than: {}", cutoffTime);
        return metricsService.cleanupOldMetrics(cutoffTime)
                .then(Mono.fromCallable(() -> {
                    Map<String, Object> response = new HashMap<>();
                    response.put("status", "success");
                    response.put("message", "Metrics cleanup completed");
                    response.put("cutoffTime", cutoffTime);
                    return ResponseEntity.ok(response);
                }))
                .onErrorReturn(ResponseEntity.status(500).body(Map.of(
                        "status", "error",
                        "message", "Failed to complete metrics cleanup"
                )));
    }

    @GetMapping("/stats")
    public Mono<ResponseEntity<Map<String, Object>>> getDatabaseStats() {
        return Mono.zip(
                messageLogService.getMessageCountByTopic("reactive-messages"),
                metricsService.getMetricCount("messages.sent"),
                metricsService.getMetricCount("messages.consumed")
        ).map(tuple -> {
            Map<String, Object> response = new HashMap<>();
            response.put("totalMessages", tuple.getT1());
            response.put("messagesSent", tuple.getT2());
            response.put("messagesConsumed", tuple.getT3());
            response.put("timestamp", LocalDateTime.now());
            return ResponseEntity.ok(response);
        }).onErrorReturn(ResponseEntity.status(500).body(Map.of(
                "error", "Failed to retrieve database stats"
        )));
    }
}