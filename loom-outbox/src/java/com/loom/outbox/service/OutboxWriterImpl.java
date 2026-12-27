package com.loom.outbox.service;

import com.loom.outbox.api.OutboxWriter;
import com.loom.outbox.model.OutboxEvent;
import com.loom.outbox.model.OutboxSinkType;
import com.loom.outbox.model.OutboxStatus;
import com.loom.outbox.repository.OutboxEventRepository;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.UUID;

@Service
public class OutboxWriterImpl implements OutboxWriter {

    private final OutboxEventRepository repository;
    private final int defaultMaxAttempts;

    public OutboxWriterImpl(
            OutboxEventRepository repository,
            @Value("${loom.outbox.max-attempts:5}") int defaultMaxAttempts) {
        this.repository = repository;
        this.defaultMaxAttempts = Math.max(1, defaultMaxAttempts);
    }

    @Override
    @Transactional(propagation = Propagation.MANDATORY)
    public void enqueue(
            String aggregateType,
            String aggregateId,
            OutboxSinkType sinkType,
            String destination,
            String partitionKey,
            String eventType,
            String payloadJson,
            String headersJson) {
        Instant now = Instant.now();

        OutboxEvent event = new OutboxEvent();
        event.setEventId(UUID.randomUUID());
        event.setAggregateType(aggregateType);
        event.setAggregateId(aggregateId);
        event.setSinkType(sinkType);
        event.setDestination(destination);
        event.setPartitionKey((partitionKey == null || partitionKey.isBlank()) ? aggregateId : partitionKey);
        event.setEventType(eventType);
        event.setPayloadJson(payloadJson);
        event.setHeadersJson(headersJson);
        event.setStatus(OutboxStatus.PENDING);
        event.setAttempts(0);
        event.setMaxAttempts(defaultMaxAttempts);
        event.setNextAttemptAt(now);
        event.setCreatedAt(now);
        event.setUpdatedAt(now);

        repository.save(event);
    }
}