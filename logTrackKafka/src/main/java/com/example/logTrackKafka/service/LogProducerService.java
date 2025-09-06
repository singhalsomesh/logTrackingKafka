package com.example.logTrackKafka.service;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.concurrent.CompletableFuture;

@Service
public class LogProducerService {

    private static final Logger logger = LogManager.getLogger(LogProducerService.class);
    private static final DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    @Autowired
    private KafkaTemplate<String, String> kafkaTemplate;

    @Value("${kafka.topic.spring-logs}")
    private String topicName;

    public void sendLogMessage(String logLevel, String message, String source) {
        // Add context for structured logging
        ThreadContext.put("kafkaOperation", "send");
        ThreadContext.put("logLevel", logLevel);
        ThreadContext.put("source", source);
        
        try {
            String timestamp = LocalDateTime.now().format(formatter);
            String logMessage = createLogMessage(timestamp, logLevel, message, source);
            
            // Send message with a key based on log level for partitioning
            CompletableFuture<SendResult<String, String>> future = 
                kafkaTemplate.send(topicName, logLevel, logMessage);
            
            future.whenComplete((result, ex) -> {
                if (ex == null) {
                    ThreadContext.put("offset", String.valueOf(result.getRecordMetadata().offset()));
                    ThreadContext.put("partition", String.valueOf(result.getRecordMetadata().partition()));
                    logger.info("Successfully sent log message to Kafka - Topic: {}, Partition: {}, Offset: {}", 
                        topicName, result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                } else {
                    ThreadContext.put("error", ex.getMessage());
                    logger.error("Failed to send log message to Kafka", ex);
                }
                ThreadContext.clearAll();
            });
        } catch (Exception e) {
            logger.error("Error preparing log message for Kafka", e);
            ThreadContext.clearAll();
        }
    }

    public void sendInfoLog(String message, String source) {
        sendLogMessage("INFO", message, source);
    }

    public void sendErrorLog(String message, String source) {
        sendLogMessage("ERROR", message, source);
    }

    public void sendWarnLog(String message, String source) {
        sendLogMessage("WARN", message, source);
    }

    public void sendDebugLog(String message, String source) {
        sendLogMessage("DEBUG", message, source);
    }

    private String createLogMessage(String timestamp, String logLevel, String message, String source) {
        return String.format("[%s] [%s] [%s] %s", timestamp, logLevel, source, message);
    }
}
