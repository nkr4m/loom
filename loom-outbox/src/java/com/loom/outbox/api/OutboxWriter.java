package com.loom.outbox.api;

import com.loom.outbox.model.OutboxSinkType;

public interface OutboxWriter {

    /**
     * Must be called inside an existing @Transactional boundary (Propagation.MANDATORY)
     * so the outbox row commits or rolls back atomically with the state change.
     */
    void enqueue(
            String aggregateType,
            String aggregateId,
            OutboxSinkType sinkType,
            String destination,
            String partitionKey,
            String eventType,
            String payloadJson,
            String headersJson
    );
}