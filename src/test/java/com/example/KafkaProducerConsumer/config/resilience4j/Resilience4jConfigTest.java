package com.example.KafkaProducerConsumer.config.resilience4j;

import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.github.resilience4j.timelimiter.TimeLimiterConfig;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class Resilience4jConfigTest {

    @Test
    void testKafkaCircuitBreakerConfig() {
        Resilience4jConfig config = new Resilience4jConfig();
        CircuitBreakerConfig circuitBreakerConfig = config.kafkaCircuitBreakerConfig();
        
        assertNotNull(circuitBreakerConfig);
        assertEquals(50, circuitBreakerConfig.getFailureRateThreshold(), 0.1);
        assertEquals(10, circuitBreakerConfig.getSlidingWindowSize());
    }

    @Test
    void testDatabaseCircuitBreakerConfig() {
        Resilience4jConfig config = new Resilience4jConfig();
        CircuitBreakerConfig circuitBreakerConfig = config.databaseCircuitBreakerConfig();
        
        assertNotNull(circuitBreakerConfig);
        assertEquals(50, circuitBreakerConfig.getFailureRateThreshold(), 0.1);
        assertEquals(15, circuitBreakerConfig.getSlidingWindowSize());
    }

    @Test
    void testTimeLimiterConfig() {
        Resilience4jConfig config = new Resilience4jConfig();
        TimeLimiterConfig timeLimiterConfig = config.timeLimiterConfig();
        
        assertNotNull(timeLimiterConfig);
        assertEquals(java.time.Duration.ofSeconds(5), timeLimiterConfig.getTimeoutDuration());
    }
}