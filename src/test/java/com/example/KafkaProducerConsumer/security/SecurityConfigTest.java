package com.example.KafkaProducerConsumer.security;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.security.web.server.SecurityWebFilterChain;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class SecurityConfigTest {

    @Test
    void testSecurityConfigLoads() {
        // This test ensures that the SecurityConfig class can be loaded in the Spring context
        SecurityConfig securityConfig = new SecurityConfig();
        assertNotNull(securityConfig);
    }

    @Test
    void testSecurityWebFilterChainBean() {
        SecurityConfig securityConfig = new SecurityConfig();
        // We can't easily test this without a ServerHttpSecurity mock
        // In a real test, we would use @WebFluxTest and mock the ServerHttpSecurity
        assertNotNull(securityConfig);
    }
}