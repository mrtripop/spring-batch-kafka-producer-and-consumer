package com.example.KafkaProducerConsumer.controller;

import com.example.KafkaProducerConsumer.exception.KafkaProcessingException;
import com.example.KafkaProducerConsumer.exception.MessageProcessingException;
import com.example.KafkaProducerConsumer.model.Message;
import com.example.KafkaProducerConsumer.service.ReactiveKafkaConsumerService;
import com.example.KafkaProducerConsumer.service.ReactiveKafkaProducerService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.*;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/kafka")
@RequiredArgsConstructor
@Slf4j
@Validated
public class KafkaController {

    private final ReactiveKafkaProducerService producerService;
    private final ReactiveKafkaConsumerService consumerService;

    @PostMapping("/send")
    public Mono<ResponseEntity<Map<String, Object>>> sendMessage(@Valid @RequestBody MessageRequest request) {
        log.info("Received request to send message: {} from sender: {}", request.content(), request.sender());
        
        return producerService.sendSimpleMessage(request.content(), request.sender())
                .map(result -> {
                    Map<String, Object> response = new HashMap<>();
                    response.put("status", "success");
                    response.put("message", "Message sent successfully");
                    response.put("data", result);
                    return ResponseEntity.ok(response);
                })
                .onErrorResume(KafkaProcessingException.class, ex -> {
                    log.error("Kafka processing error: {}", ex.getMessage());
                    Map<String, Object> errorResponse = new HashMap<>();
                    errorResponse.put("status", "error");
                    errorResponse.put("message", "Kafka service temporarily unavailable");
                    errorResponse.put("error", ex.getMessage());
                    return Mono.just(ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                            .body(errorResponse));
                })
                .onErrorResume(MessageProcessingException.class, ex -> {
                    log.error("Message processing error: {}", ex.getMessage());
                    Map<String, Object> errorResponse = new HashMap<>();
                    errorResponse.put("status", "error");
                    errorResponse.put("message", "Invalid message format");
                    errorResponse.put("error", ex.getMessage());
                    return Mono.just(ResponseEntity.badRequest()
                            .body(errorResponse));
                })
                .onErrorReturn(ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                        .body(Map.of(
                                "status", "error",
                                "message", "Failed to send message"
                        )));
    }

    @PostMapping("/send-message")
    public Mono<ResponseEntity<Map<String, Object>>> sendCompleteMessage(@Valid @RequestBody Message message) {
        log.info("Received request to send complete message: {}", message);
        
        return producerService.sendMessage(message)
                .map(result -> {
                    Map<String, Object> response = new HashMap<>();
                    response.put("status", "success");
                    response.put("message", "Message sent successfully");
                    response.put("data", result);
                    return ResponseEntity.ok(response);
                })
                .onErrorResume(KafkaProcessingException.class, ex -> {
                    log.error("Kafka processing error: {}", ex.getMessage());
                    Map<String, Object> errorResponse = new HashMap<>();
                    errorResponse.put("status", "error");
                    errorResponse.put("message", "Kafka service temporarily unavailable");
                    errorResponse.put("error", ex.getMessage());
                    return Mono.just(ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                            .body(errorResponse));
                })
                .onErrorResume(MessageProcessingException.class, ex -> {
                    log.error("Message processing error: {}", ex.getMessage());
                    Map<String, Object> errorResponse = new HashMap<>();
                    errorResponse.put("status", "error");
                    errorResponse.put("message", "Invalid message format");
                    errorResponse.put("error", ex.getMessage());
                    return Mono.just(ResponseEntity.badRequest()
                            .body(errorResponse));
                })
                .onErrorReturn(ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                        .body(Map.of(
                                "status", "error",
                                "message", "Failed to send message"
                        )));
    }

    @GetMapping(value = "/messages/stream", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
    public Flux<Message> getMessageStream() {
        log.info("Client subscribed to message stream");
        return consumerService.getMessageStream()
                .delayElements(Duration.ofMillis(100)) // Add small delay to prevent overwhelming clients
                .onErrorResume(error -> {
                    log.error("Error in message stream: {}", error.getMessage());
                    return Flux.empty();
                });
    }

    @GetMapping("/messages/recent")
    public Mono<ResponseEntity<Flux<Message>>> getRecentMessages(@RequestParam(defaultValue = "10") int limit) {
        if (limit <= 0 || limit > 100) {
            return Mono.just(ResponseEntity.badRequest().build());
        }
        
        log.info("Request for recent messages with limit: {}", limit);
        Flux<Message> messages = consumerService.getRecentMessages(limit);
        return Mono.just(ResponseEntity.ok(messages));
    }

    @GetMapping("/health")
    public Mono<ResponseEntity<Map<String, Object>>> health() {
        Map<String, Object> response = new HashMap<>();
        response.put("status", "UP");
        response.put("service", "Reactive Kafka Producer/Consumer");
        response.put("timestamp", java.time.LocalDateTime.now().toString());
        return Mono.just(ResponseEntity.ok(response));
    }

    public record MessageRequest(
            @NotBlank(message = "Content is required")
            @Size(max = 1000, message = "Content must be less than 1000 characters")
            String content,
            
            @NotBlank(message = "Sender is required")
            @Size(max = 100, message = "Sender must be less than 100 characters")
            String sender
    ) {}
}