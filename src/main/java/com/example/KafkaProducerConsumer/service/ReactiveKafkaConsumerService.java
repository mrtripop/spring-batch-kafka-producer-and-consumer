package com.example.KafkaProducerConsumer.service;

import com.example.KafkaProducerConsumer.exception.MessageProcessingException;
import com.example.KafkaProducerConsumer.model.Message;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.resilience4j.reactor.circuitbreaker.operator.CircuitBreakerOperator;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.kafka.receiver.KafkaReceiver;
import reactor.kafka.receiver.ReceiverRecord;
import reactor.util.retry.Retry;

import java.time.Duration;
import java.util.concurrent.TimeoutException;

@Service
@RequiredArgsConstructor
@Slf4j
public class ReactiveKafkaConsumerService {

    private final KafkaReceiver<String, String> kafkaReceiver;
    private final ObjectMapper objectMapper;
    private final DeadLetterQueueService deadLetterQueueService;

    @Value("${reactive.kafka.consumer.concurrency:3}")
    private int concurrency;

    private final Sinks.Many<Message> messagesSink = Sinks.many().multicast().onBackpressureBuffer();
    private Disposable consumerDisposable;
    
    // Circuit breaker for message processing
    private final CircuitBreaker messageProcessingCircuitBreaker = CircuitBreaker.ofDefaults("messageProcessing");

    @PostConstruct
    public void startConsuming() {
        log.info("Starting reactive Kafka consumer with concurrency: {}", concurrency);
        
        consumerDisposable = kafkaReceiver.receive()
                .limitRate(concurrency)
                .flatMap(this::processRecordWithCircuitBreaker, concurrency)
                .doOnError(error -> log.error("Error in Kafka consumer: {}", error.getMessage()))
                .retryWhen(Retry.backoff(3, Duration.ofSeconds(1))
                        .filter(throwable -> !(throwable instanceof MessageProcessingException)))
                .subscribe();
        
        log.info("Reactive Kafka consumer started successfully");
    }

    private Mono<Void> processRecordWithCircuitBreaker(ReceiverRecord<String, String> record) {
        return Mono.just(record)
                .transform(CircuitBreakerOperator.of(messageProcessingCircuitBreaker))
                .flatMap(this::processRecord)
                .onErrorResume(throwable -> {
                    log.error("Circuit breaker is open or message processing failed: {}", throwable.getMessage());
                    // Send to DLQ instead of just acknowledging
                    return sendToDLQ(record, throwable.getMessage())
                            .then(Mono.fromRunnable(record.receiverOffset()::acknowledge));
                });
    }

    private Mono<Void> processRecord(ReceiverRecord<String, String> record) {
        return Mono.fromCallable(() -> {
                    try {
                        Message message = objectMapper.readValue(record.value(), Message.class);
                        log.info("Received message: {} from topic: {} partition: {} offset: {}", 
                                message.getContent(), 
                                record.topic(), 
                                record.partition(), 
                                record.offset());
                        
                        // Emit the message to the sink for subscribers
                        messagesSink.tryEmitNext(message);
                        
                        return message;
                    } catch (Exception e) {
                        log.error("Error deserializing message: {}", e.getMessage());
                        throw new MessageProcessingException("Failed to deserialize message", e);
                    }
                })
                .then(Mono.fromRunnable(record.receiverOffset()::acknowledge))
                .then()
                .doOnSuccess(v -> log.debug("Message processed and acknowledged"))
                .onErrorResume(error -> {
                    log.error("Error processing record, sending to DLQ: {}", error.getMessage());
                    return sendToDLQ(record, error.getMessage())
                            .then(Mono.fromRunnable(record.receiverOffset()::acknowledge));
                });
    }

    private Mono<Void> sendToDLQ(ReceiverRecord<String, String> record, String errorMessage) {
        return Mono.fromCallable(() -> {
                    try {
                        Message message = objectMapper.readValue(record.value(), Message.class);
                        return message;
                    } catch (Exception e) {
                        // If we can't parse the message, create a basic one for DLQ
                        Message fallbackMessage = new Message(
                                "UNPARSEABLE MESSAGE: " + record.value(), 
                                "SYSTEM"
                        );
                        return fallbackMessage;
                    }
                })
                .flatMap(message -> deadLetterQueueService.sendToDLQ(message, record.topic(), errorMessage))
                .onErrorResume(error -> {
                    log.error("Failed to send message to DLQ: {}", error.getMessage());
                    return Mono.empty();
                });
    }

    public Flux<Message> getMessageStream() {
        return messagesSink.asFlux()
                .doOnSubscribe(subscription -> log.info("New subscriber to message stream"))
                .doOnCancel(() -> log.info("Subscriber cancelled message stream"));
    }

    public Flux<Message> getRecentMessages(int limit) {
        return getMessageStream()
                .take(limit)
                .timeout(Duration.ofSeconds(10))
                .doOnComplete(() -> log.info("Completed recent messages stream with limit: {}", limit))
                .onErrorResume(TimeoutException.class, error -> {
                    log.warn("Timeout while fetching recent messages: {}", error.getMessage());
                    return Flux.empty();
                });
    }

    @PreDestroy
    public void stopConsuming() {
        if (consumerDisposable != null && !consumerDisposable.isDisposed()) {
            consumerDisposable.dispose();
            log.info("Kafka consumer stopped");
        }
        
        messagesSink.tryEmitComplete();
    }
    
    // Expose circuit breaker metrics
    public CircuitBreaker getMessageProcessingCircuitBreaker() {
        return messageProcessingCircuitBreaker;
    }
}