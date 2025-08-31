package com.example.KafkaProducerConsumer.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.web.cors.reactive.CorsWebFilter;

import static org.junit.jupiter.api.Assertions.*;

@SpringBootTest
class WebConfigTest {

    @Test
    void testWebConfigLoads() {
        // This test ensures that the WebConfig class can be loaded in the Spring context
        WebConfig webConfig = new WebConfig();
        assertNotNull(webConfig);
    }

    @Test
    void testObjectMapperBean() {
        WebConfig webConfig = new WebConfig();
        ObjectMapper objectMapper = webConfig.objectMapper();
        assertNotNull(objectMapper);
    }

    @Test
    void testCorsWebFilterBean() {
        WebConfig webConfig = new WebConfig();
        CorsWebFilter corsWebFilter = webConfig.corsWebFilter();
        assertNotNull(corsWebFilter);
    }
}