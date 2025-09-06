package com.example.logTrackKafka.service;

import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.apache.logging.log4j.ThreadContext;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Service;

import java.io.FileWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.format.DateTimeFormatter;

@Service
public class LogConsumerService {

    private static final Logger logger = LogManager.getLogger(LogConsumerService.class);
    private static final String LOG_DIRECTORY = "logs";
    private static final DateTimeFormatter dateFormatter = DateTimeFormatter.ofPattern("yyyy-MM-dd");

    @KafkaListener(topics = "${kafka.topic.spring-logs}", groupId = "${spring.kafka.consumer.group-id}")
    public void consumeLogMessage(@Payload String message,
                                 @Header(KafkaHeaders.RECEIVED_KEY) String key,
                                 @Header(KafkaHeaders.RECEIVED_PARTITION) int partition,
                                 @Header(KafkaHeaders.OFFSET) long offset) {
        
        // Add context for structured logging
        ThreadContext.put("kafkaOperation", "consume");
        ThreadContext.put("partition", String.valueOf(partition));
        ThreadContext.put("offset", String.valueOf(offset));
        ThreadContext.put("key", key);
        
        try {
            logger.info("Successfully consumed message from Kafka - Partition: {}, Offset: {}, Key: {}", 
                       partition, offset, key);
            
            // Write log to file
            writeLogToFile(message, key, partition);
            
        } catch (Exception e) {
            logger.error("Error processing consumed message", e);
        } finally {
            ThreadContext.clearAll();
        }
    }

    private void writeLogToFile(String logMessage, String logLevel, int partition) {
        try {
            // Create log directory if it doesn't exist
            Path logDir = Paths.get(LOG_DIRECTORY);
            if (!Files.exists(logDir)) {
                Files.createDirectories(logDir);
            }

            // Create filename based on date and log level
            String currentDate = LocalDate.now().format(dateFormatter);
            String filename = String.format("%s_%s_partition_%d.log", currentDate, logLevel, partition);
            Path logFile = logDir.resolve(filename);

            // Append log message to file
            try (FileWriter writer = new FileWriter(logFile.toFile(), true)) {
                writer.write(logMessage + System.lineSeparator());
                writer.flush();
            }

            logger.debug("Log message written to file: {}", logFile.toString());

        } catch (IOException e) {
            logger.error("Error writing log to file: {}", e.getMessage(), e);
        }
    }

    public void createLogSummary() {
        try {
            Path logDir = Paths.get(LOG_DIRECTORY);
            if (!Files.exists(logDir)) {
                return;
            }

            String currentDate = LocalDate.now().format(dateFormatter);
            String summaryFilename = currentDate + "_log_summary.txt";
            Path summaryFile = logDir.resolve(summaryFilename);

            try (FileWriter writer = new FileWriter(summaryFile.toFile(), false)) {
                writer.write("Log Summary for " + currentDate + System.lineSeparator());
                writer.write("=====================================\n");
                
                Files.list(logDir)
                    .filter(path -> path.toString().endsWith(".log") && path.toString().contains(currentDate))
                    .forEach(path -> {
                        try {
                            long lineCount = Files.lines(path).count();
                            writer.write(String.format("File: %s - Lines: %d%n", path.getFileName(), lineCount));
                        } catch (IOException e) {
                            logger.error("Error reading file: {}", path, e);
                        }
                    });
                writer.flush();
            }

            logger.info("Log summary created: {}", summaryFile.toString());

        } catch (IOException e) {
            logger.error("Error creating log summary: {}", e.getMessage(), e);
        }
    }
}
