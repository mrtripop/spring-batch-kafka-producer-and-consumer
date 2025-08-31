package com.example.KafkaProducerConsumer.entity;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import org.springframework.data.annotation.Id;
import org.springframework.data.mongodb.core.mapping.Document;

import java.math.BigDecimal;
import java.time.LocalDateTime;

@Data
@NoArgsConstructor
@AllArgsConstructor
@Document(collection = "app_metrics") // MongoDB collection - auto-created!
public class AppMetrics {
    
    @Id
    private String id; // MongoDB uses String IDs
    
    private String metricName;
    private BigDecimal metricValue;
    private String metricType;
    private String tags; // JSON string
    private LocalDateTime recordedAt;
    
    public AppMetrics(String metricName, BigDecimal metricValue, String metricType) {
        this.metricName = metricName;
        this.metricValue = metricValue;
        this.metricType = metricType;
        this.recordedAt = LocalDateTime.now();
    }
    
    public AppMetrics(String metricName, BigDecimal metricValue, String metricType, String tags) {
        this(metricName, metricValue, metricType);
        this.tags = tags;
    }
}