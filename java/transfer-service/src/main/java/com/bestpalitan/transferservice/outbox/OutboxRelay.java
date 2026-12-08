package com.bestpalitan.transferservice.outbox;

import java.time.OffsetDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;

/**
 * Publishes pending outbox rows to Kafka in id order and stamps publishedAt.
 * Delivery is at-least-once: if the process dies after Kafka accepted a message
 * but before the commit, the row is sent again on restart, so consumers must be
 * idempotent.
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class OutboxRelay {

    private static final TypeReference<Map<String, Object>> MAP_TYPE = new TypeReference<>() {
    };

    private final OutboxEventRepository repository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final ObjectMapper objectMapper;

    @Value("${app.outbox.producer}")
    private String producer;

    @Value("${app.outbox.batch-size:50}")
    private int batchSize;

    // @Transactional on the scheduled method itself: the scheduler invokes it through the Spring proxy.
    @Scheduled(fixedDelayString = "${app.outbox.poll-interval-ms:500}")
    @Transactional
    public void publishPending() {
        List<OutboxEvent> rows = repository.lockPending(producer, batchSize);
        for (OutboxEvent row : rows) {
            try {
                Map<String, Object> payload = objectMapper.readValue(row.getPayload(), MAP_TYPE);
                kafkaTemplate.send(row.getTopic(), row.getEventKey(), payload).get(10, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            } catch (Exception e) {
                // Stop at the first failure so later events never overtake this one.
                // Rows already sent in this batch are still committed.
                log.warn("Failed to publish outbox event id={} to {}: {}", row.getId(), row.getTopic(), e.toString());
                break;
            }
            row.setPublishedAt(OffsetDateTime.now());
        }
    }
}
