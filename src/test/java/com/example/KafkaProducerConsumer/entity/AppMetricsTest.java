package com.example.KafkaProducerConsumer.entity;

import org.junit.jupiter.api.Test;
import java.math.BigDecimal;
import java.time.LocalDateTime;
import static org.junit.jupiter.api.Assertions.*;

class AppMetricsTest {

    @Test
    void testAppMetricsNoArgsConstructor() {
        AppMetrics appMetrics = new AppMetrics();
        
        assertNotNull(appMetrics);
        assertNull(appMetrics.getId());
        assertNull(appMetrics.getMetricName());
        assertNull(appMetrics.getMetricValue());
        assertNull(appMetrics.getMetricType());
        assertNull(appMetrics.getTags());
        assertNull(appMetrics.getRecordedAt());
    }

    @Test
    void testAppMetricsAllArgsConstructor() {
        String id = "test-id";
        String metricName = "test.metric";
        BigDecimal metricValue = BigDecimal.valueOf(100.5);
        String metricType = "GAUGE";
        String tags = "{\"service\":\"test\"}";
        LocalDateTime recordedAt = LocalDateTime.now();
        
        AppMetrics appMetrics = new AppMetrics(id, metricName, metricValue, metricType, tags, recordedAt);
        
        assertNotNull(appMetrics);
        assertEquals(id, appMetrics.getId());
        assertEquals(metricName, appMetrics.getMetricName());
        assertEquals(metricValue, appMetrics.getMetricValue());
        assertEquals(metricType, appMetrics.getMetricType());
        assertEquals(tags, appMetrics.getTags());
        assertEquals(recordedAt, appMetrics.getRecordedAt());
    }

    @Test
    void testAppMetricsConstructorWithRequiredFields() {
        String metricName = "test.metric";
        BigDecimal metricValue = BigDecimal.valueOf(100.5);
        String metricType = "GAUGE";
        
        AppMetrics appMetrics = new AppMetrics(metricName, metricValue, metricType);
        
        assertNotNull(appMetrics);
        assertEquals(metricName, appMetrics.getMetricName());
        assertEquals(metricValue, appMetrics.getMetricValue());
        assertEquals(metricType, appMetrics.getMetricType());
        assertNotNull(appMetrics.getRecordedAt());
    }

    @Test
    void testAppMetricsConstructorWithTags() {
        String metricName = "test.metric";
        BigDecimal metricValue = BigDecimal.valueOf(100.5);
        String metricType = "GAUGE";
        String tags = "{\"service\":\"test\"}";
        
        AppMetrics appMetrics = new AppMetrics(metricName, metricValue, metricType, tags);
        
        assertNotNull(appMetrics);
        assertEquals(metricName, appMetrics.getMetricName());
        assertEquals(metricValue, appMetrics.getMetricValue());
        assertEquals(metricType, appMetrics.getMetricType());
        assertEquals(tags, appMetrics.getTags());
        assertNotNull(appMetrics.getRecordedAt());
    }

    @Test
    void testAppMetricsSettersAndGetters() {
        AppMetrics appMetrics = new AppMetrics();
        
        String id = "test-id";
        String metricName = "test.metric";
        BigDecimal metricValue = BigDecimal.valueOf(100.5);
        String metricType = "GAUGE";
        String tags = "{\"service\":\"test\"}";
        LocalDateTime recordedAt = LocalDateTime.now();
        
        appMetrics.setId(id);
        appMetrics.setMetricName(metricName);
        appMetrics.setMetricValue(metricValue);
        appMetrics.setMetricType(metricType);
        appMetrics.setTags(tags);
        appMetrics.setRecordedAt(recordedAt);
        
        assertEquals(id, appMetrics.getId());
        assertEquals(metricName, appMetrics.getMetricName());
        assertEquals(metricValue, appMetrics.getMetricValue());
        assertEquals(metricType, appMetrics.getMetricType());
        assertEquals(tags, appMetrics.getTags());
        assertEquals(recordedAt, appMetrics.getRecordedAt());
    }

    @Test
    void testAppMetricsToString() {
        AppMetrics appMetrics = new AppMetrics("test.metric", BigDecimal.valueOf(100.5), "GAUGE");
        
        String toString = appMetrics.toString();
        assertNotNull(toString);
        assertTrue(toString.contains("test.metric"));
        assertTrue(toString.contains("GAUGE"));
    }
}