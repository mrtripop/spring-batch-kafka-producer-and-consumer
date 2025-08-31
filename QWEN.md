# KafkaProducerConsumer Application Architecture

## Overview
This is a reactive Spring Boot application that implements a Kafka producer/consumer system with MongoDB persistence. The application provides REST APIs for sending messages to Kafka topics and consuming messages in real-time via Server-Sent Events (SSE).

## Core Technologies
- **Spring Boot 3.5.4** with WebFlux (reactive programming model)
- **Reactor Kafka** for reactive Kafka integration
- **MongoDB** with reactive driver for data persistence
- **Lombok** for reducing boilerplate code
- **Docker Compose** for infrastructure setup
- **Resilience4j** for circuit breaker pattern
- **Spring Security** for security enhancements
- **Spring Actuator** for monitoring and observability
- **OpenAPI/Swagger** for API documentation

## Package Structure
```
com.example.KafkaProducerConsumer
├── config/          # Configuration classes for Kafka and Web
├── controller/      # REST API controllers
├── entity/          # MongoDB entities
├── exception/       # Custom exception classes
├── model/          # Data models
├── repository/     # MongoDB reactive repositories
├── service/        # Business logic services
└── KafkaProducerConsumerApplication.java  # Main application class
```

## Key Components

### Kafka Integration
- **ReactiveKafkaProducerService**: Sends messages to Kafka topics using Reactor Kafka with circuit breaker protection
- **ReactiveKafkaConsumerService**: Consumes messages from Kafka topics and streams them to clients with DLQ support
- **KafkaConfig**: Configures Kafka producer and consumer with proper serializers/deserializers
- **DeadLetterQueueService**: Handles failed messages by sending them to a DLQ topic and persisting error details

### Data Model
- **Message**: Core model representing messages with content, sender, and timestamp
- **MessageLog**: MongoDB entity for persisting consumed messages with Kafka metadata
- **AppMetrics**: MongoDB entity for storing application metrics

### Exception Handling
- **MessageProcessingException**: For message processing errors
- **MessagePersistenceException**: For database persistence errors
- **KafkaProcessingException**: For Kafka-related errors

### Persistence Layer
- **MessageLogRepository**: Reactive MongoDB repository with custom query methods
- **AppMetricsRepository**: Reactive MongoDB repository for metrics

### Business Services
- **MessageLogService**: Handles message persistence and retrieval with circuit breaker protection
- **MetricsService**: Records and retrieves application metrics with circuit breaker protection
- **DemoService**: Sends periodic demo messages and application startup notifications with metrics collection
- **DeadLetterQueueService**: Handles failed messages by sending them to DLQ

### API Controllers
- **KafkaController**: Exposes endpoints for sending messages and streaming consumed messages with validation
- **DatabaseController**: Provides endpoints for querying persisted messages and metrics with validation
- **MonitoringController**: Exposes circuit breaker metrics and monitoring endpoints

### Security
- **SecurityConfig**: Spring Security configuration with improved CORS settings

## Reactive Architecture
The application uses Spring WebFlux and Reactor Kafka to implement a fully non-blocking, reactive system:
- Messages are streamed to clients using Server-Sent Events (SSE)
- All database operations are reactive (non-blocking)
- Kafka operations use reactive streams
- Circuit breaker pattern implemented with Resilience4j

## Infrastructure
The docker-compose.yml defines:
- **ZooKeeper**: For Kafka coordination
- **Kafka**: Message broker
- **Kafka UI**: Web interface for monitoring Kafka
- **MongoDB**: Database for message and metrics persistence

## Key Features
- Real-time message streaming via SSE
- Message persistence with Kafka metadata (topic, partition, offset)
- Application metrics collection
- RESTful APIs for message operations
- Automatic cleanup of old data
- Health checks and monitoring endpoints
- Dead Letter Queue (DLQ) for failed messages
- Circuit breaker pattern for resilience
- Input validation and security enhancements
- OpenAPI/Swagger documentation
- Structured logging

## API Endpoints

### Kafka Operations
- `POST /api/kafka/send` - Send a simple message (with validation)
- `POST /api/kafka/send-message` - Send a complete message object (with validation)
- `GET /api/kafka/messages/stream` - Stream messages in real-time (SSE)
- `GET /api/kafka/messages/recent?limit=10` - Get recent messages
- `GET /api/kafka/health` - Health check

### Database Operations
- `GET /api/database/messages/recent?limit=20` - Get recent messages from database
- `GET /api/database/messages/sender/{sender}` - Get messages by sender
- `GET /api/database/messages/topic/{topicName}` - Get messages by topic
- `GET /api/database/messages/search?query=term` - Search messages by content
- `GET /api/database/messages/count/sender/{sender}` - Count messages by sender
- `GET /api/database/messages/count/topic/{topicName}` - Count messages by topic
- `GET /api/database/messages/time-range?startTime=2023-01-01T00:00:00` - Get messages in time range
- `GET /api/database/metrics/{metricName}` - Get metrics by name
- `GET /api/database/metrics/since?startTime=2023-01-01T00:00:00` - Get metrics since time
- `GET /api/database/metrics/{metricName}/count` - Count metrics by name
- `DELETE /api/database/messages/cleanup?cutoffTime=2023-01-01T00:00:00` - Cleanup old messages
- `DELETE /api/database/metrics/cleanup?cutoffTime=2023-01-01T00:00:00` - Cleanup old metrics
- `GET /api/database/stats` - Get database statistics

### Monitoring
- `GET /api/monitoring/circuit-breaker-status` - Get circuit breaker status
- Actuator endpoints: `/actuator/health`, `/actuator/metrics`, `/actuator/prometheus`

### Documentation
- OpenAPI UI: `/swagger-ui.html`
- OpenAPI JSON: `/v3/api-docs`

## Configuration
Key configuration properties in application.properties:
- Kafka bootstrap servers: `localhost:9092`
- Kafka consumer group ID: `reactive-consumer-group`
- Reactive Kafka topic name: `reactive-messages`
- MongoDB connection: `mongodb://localhost:27017/kafka_app_db`
- Dead Letter Queue topic: `dead-letter-queue`
- Security settings for basic auth
- Resilience4j circuit breaker configurations
- Actuator endpoints configuration

## Optimizations Implemented

### High Priority (Implemented)
1. **Enhanced Error Handling and Resilience**
   - Custom exception types for different error scenarios
   - Dead Letter Queue (DLQ) implementation for failed messages
   - Proper error acknowledgment to prevent data loss
   - Circuit breaker pattern using Resilience4j for Kafka and database operations

2. **Message Processing Pipeline Improvements**
   - Dead letter queue mechanism for failed messages
   - Proper error handling with acknowledgment only after DLQ processing
   - Circuit breaker protection for message processing

### Medium Priority (Implemented)
1. **Security Enhancements**
   - Spring Security integration with improved CORS configuration
   - Input validation using Bean Validation on all API endpoints
   - Specific allowed origins instead of wildcard CORS

2. **Monitoring and Observability**
   - Actuator endpoints for health, metrics, and circuit breaker status
   - Custom metrics collection for business KPIs
   - OpenAPI/Swagger documentation
   - Circuit breaker status monitoring endpoint
   - Structured logging with detailed information

3. **Configuration and Deployment**
   - Externalized configuration with validation
   - Environment-specific configuration profiles support
   - Comprehensive application properties with Resilience4j settings
   - Security configuration with basic auth

4. **API Design Improvements**
   - Input validation with proper error messages
   - Appropriate HTTP status codes for different error scenarios
   - API documentation with OpenAPI/Swagger
   - Better error handling with specific error responses