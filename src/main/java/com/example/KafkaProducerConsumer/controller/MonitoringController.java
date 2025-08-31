package com.example.KafkaProducerConsumer.controller;

import com.example.KafkaProducerConsumer.service.ReactiveKafkaConsumerService;
import com.example.KafkaProducerConsumer.service.ReactiveKafkaProducerService;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

import java.util.HashMap;
import java.util.Map;

@RestController
@RequestMapping("/api/monitoring")
@RequiredArgsConstructor
@Slf4j
public class MonitoringController {

    private final ReactiveKafkaProducerService kafkaProducerService;
    private final ReactiveKafkaConsumerService kafkaConsumerService;

    @GetMapping("/circuit-breaker-status")
    public Mono<Map<String, Object>> getCircuitBreakerStatus() {
        CircuitBreaker producerCB = kafkaProducerService.getKafkaProducerCircuitBreaker();
        CircuitBreaker consumerCB = kafkaConsumerService.getMessageProcessingCircuitBreaker();

        Map<String, Object> response = new HashMap<>();
        
        Map<String, Object> producerStatus = new HashMap<>();
        producerStatus.put("state", producerCB.getState().toString());
        producerStatus.put("failureRate", producerCB.getMetrics().getFailureRate());
        producerStatus.put("slowCallRate", producerCB.getMetrics().getSlowCallRate());
        producerStatus.put("numberOfSuccessfulCalls", producerCB.getMetrics().getNumberOfSuccessfulCalls());
        producerStatus.put("numberOfFailedCalls", producerCB.getMetrics().getNumberOfFailedCalls());
        producerStatus.put("numberOfSlowCalls", producerCB.getMetrics().getNumberOfSlowCalls());
        producerStatus.put("numberOfBufferedCalls", producerCB.getMetrics().getNumberOfBufferedCalls());
        
        Map<String, Object> consumerStatus = new HashMap<>();
        consumerStatus.put("state", consumerCB.getState().toString());
        consumerStatus.put("failureRate", consumerCB.getMetrics().getFailureRate());
        consumerStatus.put("slowCallRate", consumerCB.getMetrics().getSlowCallRate());
        consumerStatus.put("numberOfSuccessfulCalls", consumerCB.getMetrics().getNumberOfSuccessfulCalls());
        consumerStatus.put("numberOfFailedCalls", consumerCB.getMetrics().getNumberOfFailedCalls());
        consumerStatus.put("numberOfSlowCalls", consumerCB.getMetrics().getNumberOfSlowCalls());
        consumerStatus.put("numberOfBufferedCalls", consumerCB.getMetrics().getNumberOfBufferedCalls());
        
        response.put("kafkaProducer", producerStatus);
        response.put("messageConsumer", consumerStatus);
        
        return Mono.just(response);
    }
}