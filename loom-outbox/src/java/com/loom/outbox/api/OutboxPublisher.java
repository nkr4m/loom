package com.loom.outbox.api;

import com.loom.outbox.model.OutboxEvent;
import com.loom.outbox.model.OutboxSinkType;

public interface OutboxPublisher {

    OutboxSinkType supportedSink();

    void publish(OutboxEvent event) throws Exception;
}