package com.example.KafkaProducerConsumer.controller;

import com.example.KafkaProducerConsumer.service.ReactiveKafkaConsumerService;
import com.example.KafkaProducerConsumer.service.ReactiveKafkaProducerService;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.test.context.junit.jupiter.SpringExtension;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.util.Map;

import static org.mockito.Mockito.when;

@ExtendWith(SpringExtension.class)
@WebFluxTest(MonitoringController.class)
@Import(MonitoringControllerTest.TestConfig.class)
class MonitoringControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @MockBean
    private ReactiveKafkaProducerService kafkaProducerService;

    @MockBean
    private ReactiveKafkaConsumerService kafkaConsumerService;

    @TestConfiguration
    @EnableWebFluxSecurity
    static class TestConfig {
        @Bean
        public SecurityWebFilterChain securityWebFilterChain(ServerHttpSecurity http) {
            return http
                    .authorizeExchange(exchanges -> exchanges.anyExchange().permitAll())
                    .csrf(ServerHttpSecurity.CsrfSpec::disable)
                    .build();
        }
    }

    @Test
    void testGetCircuitBreakerStatus() {
        // Arrange
        CircuitBreaker producerCB = Mockito.mock(CircuitBreaker.class);
        CircuitBreaker consumerCB = Mockito.mock(CircuitBreaker.class);
        
        when(kafkaProducerService.getKafkaProducerCircuitBreaker()).thenReturn(producerCB);
        when(kafkaConsumerService.getMessageProcessingCircuitBreaker()).thenReturn(consumerCB);
        
        CircuitBreaker.Metrics producerMetrics = Mockito.mock(CircuitBreaker.Metrics.class);
        CircuitBreaker.Metrics consumerMetrics = Mockito.mock(CircuitBreaker.Metrics.class);
        
        when(producerCB.getState()).thenReturn(CircuitBreaker.State.CLOSED);
        when(producerCB.getMetrics()).thenReturn(producerMetrics);
        when(producerMetrics.getFailureRate()).thenReturn(0.0f);
        when(producerMetrics.getSlowCallRate()).thenReturn(0.0f);
        when(producerMetrics.getNumberOfSuccessfulCalls()).thenReturn(10);
        when(producerMetrics.getNumberOfFailedCalls()).thenReturn(0);
        when(producerMetrics.getNumberOfSlowCalls()).thenReturn(0);
        when(producerMetrics.getNumberOfBufferedCalls()).thenReturn(10);
        
        when(consumerCB.getState()).thenReturn(CircuitBreaker.State.CLOSED);
        when(consumerCB.getMetrics()).thenReturn(consumerMetrics);
        when(consumerMetrics.getFailureRate()).thenReturn(0.0f);
        when(consumerMetrics.getSlowCallRate()).thenReturn(0.0f);
        when(consumerMetrics.getNumberOfSuccessfulCalls()).thenReturn(5);
        when(consumerMetrics.getNumberOfFailedCalls()).thenReturn(0);
        when(consumerMetrics.getNumberOfSlowCalls()).thenReturn(0);
        when(consumerMetrics.getNumberOfBufferedCalls()).thenReturn(5);

        // Act & Assert
        webTestClient.get()
                .uri("/api/monitoring/circuit-breaker-status")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(response -> {
                    assert response.containsKey("kafkaProducer");
                    assert response.containsKey("messageConsumer");
                });
    }
}