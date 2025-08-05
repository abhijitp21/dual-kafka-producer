package com.example.kafka.service;

import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.retry.annotation.Backoff;
import org.springframework.retry.annotation.Retryable;
import org.springframework.stereotype.Component;

@Component
public class SecondaryKafkaRetrySender {

    private final KafkaTemplate<String, String> kafkaTemplate;

    public SecondaryKafkaRetrySender(@Qualifier("secondaryKafkaTemplate") KafkaTemplate<String, String> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Retryable(
        value = { Exception.class },
        maxAttempts = 3,
        backoff = @Backoff(delay = 2000, multiplier = 2)
    )
    public void send(String topic, String message) {
        kafkaTemplate.send(topic, message)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        throw new RuntimeException("Secondary Kafka send failed", ex);
                    } else {
                        System.out.println("Secondary Kafka send succeeded.");
                    }
                });
    }
}
