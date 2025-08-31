package com.example.KafkaProducerConsumer.controller;

import com.example.KafkaProducerConsumer.model.Message;
import com.example.KafkaProducerConsumer.service.ReactiveKafkaConsumerService;
import com.example.KafkaProducerConsumer.service.ReactiveKafkaProducerService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mockito;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.reactive.WebFluxTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.security.config.annotation.web.reactive.EnableWebFluxSecurity;
import org.springframework.security.config.web.server.ServerHttpSecurity;
import org.springframework.security.web.server.SecurityWebFilterChain;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.junit.jupiter.SpringExtension;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.when;

@ExtendWith(SpringExtension.class)
@WebFluxTest(controllers = KafkaController.class, properties = {
    "spring.security.user.name=admin",
    "spring.security.user.password=admin"
})
@TestPropertySource(properties = {
    "reactive.kafka.topic.name=reactive-messages"
})
@Import(KafkaControllerTest.TestConfig.class)
class KafkaControllerTest {

    @Autowired
    private WebTestClient webTestClient;

    @MockBean
    private ReactiveKafkaProducerService producerService;

    @MockBean
    private ReactiveKafkaConsumerService consumerService;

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
    void testSendMessageSuccess() {
        // Arrange
        KafkaController.MessageRequest request = new KafkaController.MessageRequest("Test content", "Test sender");
        when(producerService.sendSimpleMessage(anyString(), anyString()))
                .thenReturn(Mono.just("message-id"));

        // Act & Assert
        webTestClient.post()
                .uri("/api/kafka/send")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(response -> {
                    assert response.get("status").equals("success");
                    assert response.get("message").equals("Message sent successfully");
                });

        Mockito.verify(producerService, Mockito.times(1))
                .sendSimpleMessage("Test content", "Test sender");
    }

    @Test
    void testSendMessageValidationError() {
        // Arrange
        KafkaController.MessageRequest request = new KafkaController.MessageRequest("", "");

        // Act & Assert
        webTestClient.post()
                .uri("/api/kafka/send")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isBadRequest();
    }

    @Test
    void testSendMessageContentTooLong() {
        // Arrange
        StringBuilder longContent = new StringBuilder();
        for (int i = 0; i < 1001; i++) {
            longContent.append("a");
        }
        KafkaController.MessageRequest request = new KafkaController.MessageRequest(longContent.toString(), "Test sender");

        // Act & Assert
        webTestClient.post()
                .uri("/api/kafka/send")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(request)
                .exchange()
                .expectStatus().isBadRequest();
    }

    @Test
    void testSendCompleteMessageSuccess() {
        // Arrange
        Message message = new Message("Test content", "Test sender");
        when(producerService.sendMessage(any(Message.class)))
                .thenReturn(Mono.just("message-id"));

        // Act & Assert
        webTestClient.post()
                .uri("/api/kafka/send-message")
                .contentType(MediaType.APPLICATION_JSON)
                .bodyValue(message)
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(response -> {
                    assert response.get("status").equals("success");
                    assert response.get("message").equals("Message sent successfully");
                });

        Mockito.verify(producerService, Mockito.times(1))
                .sendMessage(any(Message.class));
    }

    @Test
    void testGetMessageStream() {
        // Arrange
        Message message1 = new Message("Content 1", "Sender 1");
        Message message2 = new Message("Content 2", "Sender 2");
        when(consumerService.getMessageStream())
                .thenReturn(Flux.just(message1, message2).delayElements(Duration.ofMillis(100)));

        // Act & Assert
        webTestClient.get()
                .uri("/api/kafka/messages/stream")
                .accept(MediaType.TEXT_EVENT_STREAM)
                .exchange()
                .expectStatus().isOk()
                .expectHeader().contentTypeCompatibleWith(MediaType.TEXT_EVENT_STREAM);
    }

    @Test
    void testGetRecentMessages() {
        // Arrange
        Message message1 = new Message("Content 1", "Sender 1");
        Message message2 = new Message("Content 2", "Sender 2");
        when(consumerService.getRecentMessages(5))
                .thenReturn(Flux.just(message1, message2));

        // Act & Assert
        webTestClient.get()
                .uri("/api/kafka/messages/recent?limit=5")
                .exchange()
                .expectStatus().isOk();
    }

    @Test
    void testGetRecentMessagesWithInvalidLimit() {
        // Act & Assert
        webTestClient.get()
                .uri("/api/kafka/messages/recent?limit=0")
                .exchange()
                .expectStatus().isBadRequest();

        webTestClient.get()
                .uri("/api/kafka/messages/recent?limit=101")
                .exchange()
                .expectStatus().isBadRequest();
    }

    @Test
    void testHealth() {
        // Act & Assert
        webTestClient.get()
                .uri("/api/kafka/health")
                .exchange()
                .expectStatus().isOk()
                .expectBody(Map.class)
                .value(response -> {
                    assert response.get("status").equals("UP");
                });
    }
}