# Kafka Producer/Consumer Application

A reactive Spring Boot application that implements a Kafka producer/consumer system with MongoDB persistence, enhanced with production-ready features.

## Features

### Core Functionality
- Reactive Kafka producer and consumer using Reactor Kafka
- MongoDB persistence for messages and metrics
- Real-time message streaming via Server-Sent Events (SSE)
- RESTful APIs for message operations

### High Priority Optimizations Implemented
1. **Enhanced Error Handling**
   - Custom exception types for different error scenarios
   - Dead Letter Queue (DLQ) implementation for failed messages
   - Proper error acknowledgment to prevent data loss

2. **Circuit Breaker Pattern**
   - Resilience4j integration for Kafka and database operations
   - Separate circuit breakers for different service components
   - Configurable failure thresholds and recovery times

### Medium Priority Optimizations Implemented
1. **Security Enhancements**
   - Spring Security integration
   - Improved CORS configuration with specific origins
   - Input validation using Bean Validation

2. **Monitoring and Observability**
   - Actuator endpoints for health, metrics, and circuit breaker status
   - Custom metrics collection for business KPIs
   - OpenAPI/Swagger documentation
   - Structured logging with detailed information

3. **Configuration Improvements**
   - Externalized configuration with validation
   - Environment-specific profiles support
   - Comprehensive application properties

## API Endpoints

### Kafka Operations
- `POST /api/kafka/send` - Send a simple message
- `POST /api/kafka/send-message` - Send a complete message object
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

## Dead Letter Queue (DLQ)

Failed messages are automatically sent to a DLQ topic (`dead-letter-queue` by default) for:
- Messages that fail to deserialize
- Messages that fail during processing
- Messages that fail to persist to database

## Circuit Breakers

The application implements circuit breakers for:
- Kafka producer operations
- Kafka consumer message processing
- Database operations for message logs
- Database operations for metrics

Circuit breakers prevent cascading failures and provide graceful degradation when dependencies are unavailable.

## Security

- CORS configured with specific allowed origins
- Input validation on all API endpoints
- Spring Security integration (basic configuration)

## Monitoring

- Health checks for all components
- Metrics collection for business and system metrics
- Circuit breaker status monitoring
- Structured logging with correlation IDs

## Prerequisites

- Java 17+
- Docker and Docker Compose
- Maven 3.6+

## Running the Application

1. Start the infrastructure:
   ```bash
   docker-compose up -d
   ```

2. Build and run the application:
   ```bash
   ./mvnw spring-boot:run
   ```

3. Access the application:
   - API: http://localhost:8080
   - Swagger UI: http://localhost:8080/swagger-ui.html
   - Kafka UI: http://localhost:8081

## Configuration

Key configuration properties can be found in `application.properties`. The application supports environment-specific profiles.

## Monitoring Endpoints

- Health: http://localhost:8080/actuator/health
- Metrics: http://localhost:8080/actuator/metrics
- Prometheus: http://localhost:8080/actuator/prometheus
- Circuit Breakers: http://localhost:8080/actuator/circuitbreakers

## Building and Testing

To compile the application:
```bash
./mvnw compile
```

To run tests:
```bash
./mvnw test
```

To build a JAR:
```bash
./mvnw package
```