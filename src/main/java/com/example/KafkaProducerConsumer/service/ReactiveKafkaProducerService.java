package com.example.KafkaProducerConsumer.service;

import com.example.KafkaProducerConsumer.exception.KafkaProcessingException;
import com.example.KafkaProducerConsumer.exception.MessageProcessingException;
import com.example.KafkaProducerConsumer.model.Message;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import lombok.Getter;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.publisher.Mono;
import reactor.kafka.sender.KafkaSender;
import reactor.kafka.sender.SenderRecord;
import reactor.util.retry.Retry;

import java.time.Duration;

@Service
@RequiredArgsConstructor
@Slf4j
public class ReactiveKafkaProducerService {

  private final KafkaSender<String, String> kafkaSender;
  private final ObjectMapper objectMapper;

  @Value("${reactive.kafka.topic.name}")
  private String topicName;

  // Expose circuit breaker metrics
  // Circuit breaker for Kafka producer
  @Getter
  private final CircuitBreaker kafkaProducerCircuitBreaker =
      CircuitBreaker.ofDefaults("kafkaProducer");

  public Mono<String> sendMessage(Message message) {
    return Mono.fromCallable(
            () -> {
              try {
                return objectMapper.writeValueAsString(message);
              } catch (JsonProcessingException e) {
                throw new MessageProcessingException("Error serializing message", e);
              }
            })
        .flatMap(this::sendToKafkaWithCircuitBreaker)
        .doOnSuccess(result -> log.info("Message sent successfully: {}", result))
        .doOnError(error -> log.error("Error sending message: {}", error.getMessage()))
        .onErrorMap(
            throwable ->
                new KafkaProcessingException("Failed to send message to Kafka", throwable));
  }

  public Mono<String> sendSimpleMessage(String content, String sender) {
    Message message = new Message(content, sender);
    return sendMessage(message);
  }

  private Mono<String> sendToKafkaWithCircuitBreaker(String messageJson) {
    return Mono.just(messageJson)
        .transform(CircuitBreakerOperator.of(kafkaProducerCircuitBreaker))
        .flatMap(this::sendToKafka)
        .retryWhen(
            Retry.backoff(3, Duration.ofSeconds(1))
                .filter(throwable -> !(throwable instanceof KafkaProcessingException)))
        .onErrorResume(
            throwable -> {
              log.error("Circuit breaker is open or Kafka send failed: {}", throwable.getMessage());
              throw new KafkaProcessingException(
                  "Kafka producer circuit breaker is open or send failed", throwable);
            });
  }

  private Mono<String> sendToKafka(String messageJson) {
    ProducerRecord<String, String> producerRecord = new ProducerRecord<>(topicName, messageJson);
    SenderRecord<String, String, String> senderRecord =
        SenderRecord.create(producerRecord, messageJson);

    return kafkaSender
        .send(Mono.just(senderRecord))
        .next()
        .map(
            result -> {
              log.info(
                  "Message sent to topic: {} with offset: {}",
                  result.recordMetadata().topic(),
                  result.recordMetadata().offset());
              return result.correlationMetadata();
            })
        .onErrorMap(
            throwable ->
                new KafkaProcessingException("Failed to send message to Kafka", throwable));
  }

  public Mono<Void> close() {
    return Mono.fromRunnable(
        () -> {
          kafkaSender.close();
          log.info("Kafka sender closed");
        });
  }
}
