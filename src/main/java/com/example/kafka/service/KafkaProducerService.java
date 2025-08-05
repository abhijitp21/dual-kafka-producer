package com.example.kafka.service;

import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;

@Service
public class KafkaProducerService {

    private final KafkaTemplate<String, String> primaryKafkaTemplate;
    private final Optional<SecondaryKafkaRetrySender> secondarySender;

    public KafkaProducerService(
        @Qualifier("primaryKafkaTemplate") KafkaTemplate<String, String> primaryKafkaTemplate,
        @Autowired(required = false) SecondaryKafkaRetrySender secondarySender
    ) {
        this.primaryKafkaTemplate = primaryKafkaTemplate;
        this.secondarySender = Optional.ofNullable(secondarySender);
    }

    public void sendMessage(String topic, String message) {
        primaryKafkaTemplate.send(topic, message)
                .thenAccept(result -> {
                    System.out.println("Primary Kafka send succeeded.");
                    secondarySender.ifPresent(sender ->
                            CompletableFuture.runAsync(() -> {
                                try {
                                    sender.send(topic, message);
                                } catch (Exception e) {
                                    System.err.println("All retries for secondary Kafka send failed: " + e.getMessage());
                                }
                            })
                    );
                })
                .exceptionally(ex -> {
                    System.err.println("Primary Kafka send failed: " + ex.getMessage());
                    return null;
                });
    }
}
