package com.bestpalitan.transferservice.outbox;

import java.util.Map;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import lombok.RequiredArgsConstructor;

/**
 * Write side of the outbox. MANDATORY propagation: it refuses to run outside a
 * transaction, so an event can never be saved without its business change.
 */
@Component
@RequiredArgsConstructor
public class OutboxWriter {

    private final OutboxEventRepository repository;
    private final ObjectMapper objectMapper;

    @Value("${app.outbox.producer}")
    private String producer;

    @Transactional(propagation = Propagation.MANDATORY)
    public void add(String topic, String key, Map<String, Object> event) {
        OutboxEvent row = new OutboxEvent();
        row.setProducer(producer);
        row.setTopic(topic);
        row.setEventKey(key);
        try {
            row.setPayload(objectMapper.writeValueAsString(event));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize outbox event for " + topic, e);
        }
        repository.save(row);
    }
}
