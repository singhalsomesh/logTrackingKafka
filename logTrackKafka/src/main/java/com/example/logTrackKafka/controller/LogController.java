package com.example.logTrackKafka.controller;

import com.example.logTrackKafka.service.LogProducerService;
import com.example.logTrackKafka.service.LogConsumerService;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/api/logs")
public class LogController {

    private static final Logger logger = LogManager.getLogger(LogController.class);

    @Autowired
    private LogProducerService logProducerService;

    @Autowired
    private LogConsumerService logConsumerService;

    @PostMapping("/send")
    public ResponseEntity<String> sendLog(@RequestBody Map<String, String> logRequest) {
        try {
            String logLevel = logRequest.getOrDefault("level", "INFO");
            String message = logRequest.getOrDefault("message", "Default log message");
            String source = logRequest.getOrDefault("source", "API");

            logProducerService.sendLogMessage(logLevel, message, source);
            return ResponseEntity.ok("Log message sent successfully");
        } catch (Exception e) {
            return ResponseEntity.badRequest().body("Error sending log: " + e.getMessage());
        }
    }

    @PostMapping("/send/info")
    public ResponseEntity<String> sendInfoLog(@RequestBody Map<String, String> logRequest) {
        try {
            String message = logRequest.getOrDefault("message", "Info log message");
            String source = logRequest.getOrDefault("source", "API");
            
            logProducerService.sendInfoLog(message, source);
            return ResponseEntity.ok("Info log sent successfully");
        } catch (Exception e) {
            return ResponseEntity.badRequest().body("Error sending info log: " + e.getMessage());
        }
    }

    @PostMapping("/send/error")
    public ResponseEntity<String> sendErrorLog(@RequestBody Map<String, String> logRequest) {
        try {
            String message = logRequest.getOrDefault("message", "Error log message");
            String source = logRequest.getOrDefault("source", "API");
            
            logProducerService.sendErrorLog(message, source);
            return ResponseEntity.ok("Error log sent successfully");
        } catch (Exception e) {
            return ResponseEntity.badRequest().body("Error sending error log: " + e.getMessage());
        }
    }

    @PostMapping("/send/warn")
    public ResponseEntity<String> sendWarnLog(@RequestBody Map<String, String> logRequest) {
        try {
            String message = logRequest.getOrDefault("message", "Warning log message");
            String source = logRequest.getOrDefault("source", "API");
            
            logProducerService.sendWarnLog(message, source);
            return ResponseEntity.ok("Warning log sent successfully");
        } catch (Exception e) {
            return ResponseEntity.badRequest().body("Error sending warning log: " + e.getMessage());
        }
    }

    @PostMapping("/send/debug")
    public ResponseEntity<String> sendDebugLog(@RequestBody Map<String, String> logRequest) {
        try {
            String message = logRequest.getOrDefault("message", "Debug log message");
            String source = logRequest.getOrDefault("source", "API");
            
            logProducerService.sendDebugLog(message, source);
            return ResponseEntity.ok("Debug log sent successfully");
        } catch (Exception e) {
            return ResponseEntity.badRequest().body("Error sending debug log: " + e.getMessage());
        }
    }

    @PostMapping("/summary")
    public ResponseEntity<String> createLogSummary() {
        try {
            logConsumerService.createLogSummary();
            return ResponseEntity.ok("Log summary created successfully");
        } catch (Exception e) {
            return ResponseEntity.badRequest().body("Error creating log summary: " + e.getMessage());
        }
    }
}
