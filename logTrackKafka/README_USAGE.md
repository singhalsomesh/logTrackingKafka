# Log Track Kafka Application with Log4j Integration

A Spring Boot application that uses Apache Kafka for log tracking with custom configuration, producer, consumer services, and advanced Log4j structured logging.

## Features

- ✅ Custom Kafka configuration with topic "spring-logs" (3 partitions)
- ✅ Log producer service for sending logs to Kafka
- ✅ Log consumer service that creates log files for tracking
- ✅ REST API endpoints for log management
- ✅ **Log4j Integration** with structured logging and ThreadContext
- ✅ Multiple log appenders (Console, File, JSON, Level-specific)
- ✅ Business logic logging service with contextual information
- ✅ Performance metrics, audit logs, and user activity tracking
- ✅ Automatic log file organization and rotation

## Prerequisites

1. **Java 17** or higher
2. **Apache Kafka** running on localhost:9092
3. **Gradle** (or use the included Gradle wrapper)

## Setup Kafka

### Option 1: Using Docker
```bash
# Start Kafka with Docker Compose
docker run -d --name kafka -p 9092:9092 apache/kafka:latest
```

### Option 2: Manual Installation
1. Download and extract Kafka from https://kafka.apache.org/downloads
2. Start Zookeeper: `bin/zookeeper-server-start.sh config/zookeeper.properties`
3. Start Kafka: `bin/kafka-server-start.sh config/server.properties`

## Running the Application

1. **Clone and navigate to the project:**
   ```bash
   cd /home/somesh/Downloads/logTrackKafka
   ```

2. **Run the application:**
   ```bash
   ./gradlew bootRun
   ```

3. **Application will start on:** http://localhost:8080

## API Endpoints

### 1. Basic Kafka Logging

#### Send Custom Log
```bash
POST /api/logs/send
Content-Type: application/json

{
    "level": "INFO",
    "message": "Your log message here",
    "source": "YourService"
}
```

### 2. Send Specific Log Levels
```bash
# Info Log
POST /api/logs/send/info
{
    "message": "Information message",
    "source": "YourService"
}

# Error Log
POST /api/logs/send/error
{
    "message": "Error occurred",
    "source": "YourService"
}

# Warning Log
POST /api/logs/send/warn
{
    "message": "Warning message",
    "source": "YourService"
}

# Debug Log
POST /api/logs/send/debug
{
    "message": "Debug information",
    "source": "YourService"
}
```

### 3. Test Endpoint
```bash
GET /api/logs/test
```
This endpoint sends sample logs to test the entire system.

### 4. Create Log Summary
```bash
POST /api/logs/summary
```
Creates a summary file of all logs for the current day.

## New Log4j Business Logic Endpoints

### 5. Business Event Logging
```bash
POST /api/logs/business/event
Content-Type: application/json

{
    "eventType": "USER_LOGIN",
    "eventData": "User authentication successful",
    "userId": "user123"
}
```

### 6. Performance Metrics
```bash
POST /api/logs/business/performance
Content-Type: application/json

{
    "operation": "DATABASE_QUERY",
    "duration": 150,
    "success": true
}
```

### 7. Audit Events
```bash
POST /api/logs/business/audit
Content-Type: application/json

{
    "action": "READ",
    "resource": "user_profile",
    "userId": "user123",
    "result": "SUCCESS"
}
```

## Log File Structure

Logs are automatically organized by Log4j appenders in the `logs/` directory:

### Log4j Generated Files:
```
logs/
├── application.log              # Main application logs
├── application.json             # Structured JSON logs
├── kafka-producer.log           # Kafka producer specific logs
├── kafka-consumer.log           # Kafka consumer specific logs
├── info.log                     # INFO level logs only
├── error.log                    # ERROR level logs only
├── warn.log                     # WARN level logs only
├── debug.log                    # DEBUG level logs only
└── application-2024-01-15-1.log # Rolled over files
```

### Legacy Kafka Consumer Files:
```
logs/
├── 2024-01-15_INFO_partition_0.log
├── 2024-01-15_ERROR_partition_1.log
├── 2024-01-15_WARN_partition_2.log
└── 2024-01-15_log_summary.txt
```

## Configuration

The application is configured via `application.properties`:

```properties
# Kafka Configuration
spring.kafka.bootstrap-servers=localhost:9092
spring.kafka.consumer.group-id=log-tracking-group

# Topic Configuration  
kafka.topic.spring-logs=spring-logs
kafka.topic.partitions=3
kafka.topic.replication-factor=1
```

## How It Works

1. **Producer Service:** Receives log messages via REST API and sends them to Kafka topic "spring-logs"
2. **Consumer Service:** Listens to the Kafka topic and writes messages to log files
3. **File Organization:** Logs are organized by date, log level, and partition for easy tracking
4. **Load Distribution:** Uses 3 partitions for better performance and load distribution

## Testing the Application

1. **Start the application** (ensure Kafka is running)
2. **Send a test request:**
   ```bash
   curl -X GET http://localhost:8080/api/logs/test
   ```
3. **Check the logs folder** for generated log files
4. **Send custom logs:**
   ```bash
   curl -X POST http://localhost:8080/api/logs/send \
     -H "Content-Type: application/json" \
     -d '{"level":"INFO","message":"Hello Kafka!","source":"TestApp"}'
   ```

## Troubleshooting

1. **Kafka Connection Issues:** Ensure Kafka is running on localhost:9092
2. **Topic Not Created:** The application automatically creates the topic on startup
3. **Log Files Not Created:** Check application logs for any file permission issues
4. **Port Conflicts:** Application runs on port 8080 by default

## Log Message Format

Each log message follows this format:
```
[2024-01-15 10:30:45] [INFO] [YourService] Your log message here
```

## Log4j Features

### Structured Logging with ThreadContext
The application uses Log4j's ThreadContext to add structured information to logs:
- **Correlation IDs** for tracing requests
- **User IDs** for user activity tracking
- **Operation context** for performance monitoring
- **Component identification** for debugging

### Multiple Appenders
- **Console Appender**: Real-time log viewing during development
- **File Appender**: Main application logs with rotation
- **JSON Appender**: Structured logs in JSON format for log analysis tools
- **Level-specific Appenders**: Separate files for each log level
- **Component-specific Appenders**: Kafka producer/consumer logs separately

### Log Rotation
- Automatic file rotation based on size (10MB) and time (daily)
- Maximum 10 rolled files kept per appender
- Prevents disk space issues in production

### Performance Benefits
- Asynchronous logging for better performance
- Efficient pattern layouts
- Minimal impact on application performance

## Example Log Output

### Console Output:
```
2024-01-15 10:30:45.123 [http-nio-8080-exec-1] INFO  [c.e.l.s.BusinessLogService] - Business event occurred: USER_LOGIN with data: User authentication successful
```

### JSON Output:
```json
{
  "@timestamp": "2024-01-15T10:30:45.123Z",
  "log.level": "INFO",
  "message": "Business event occurred: USER_LOGIN with data: User authentication successful",
  "log": {
    "logger": "com.example.logTrackKafka.service.BusinessLogService"
  },
  "labels": {
    "eventType": "USER_LOGIN",
    "userId": "user123",
    "correlationId": "abc-123-def"
  }
}
```

Enjoy tracking your logs with Kafka and Log4j! 🚀📊
