package com.loom.outbox.relay.kafka;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.type.MapType;
import com.loom.outbox.api.OutboxPublisher;
import com.loom.outbox.model.OutboxEvent;
import com.loom.outbox.model.OutboxSinkType;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Component
@ConditionalOnClass(KafkaTemplate.class)
public class KafkaOutboxPublisher implements OutboxPublisher {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final ObjectMapper objectMapper;
    private final MapType headerMapType;
    private final long sendTimeoutMs;

    public KafkaOutboxPublisher(
            KafkaTemplate<String, String> kafkaTemplate,
            ObjectMapper objectMapper) {
        this.kafkaTemplate = kafkaTemplate;
        this.objectMapper = objectMapper;
        this.headerMapType = objectMapper.getTypeFactory()
                .constructMapType(Map.class, String.class, String.class);
        this.sendTimeoutMs = 10_000L;
    }

    @Override
    public OutboxSinkType supportedSink() {
        return OutboxSinkType.KAFKA;
    }

    @Override
    public void publish(OutboxEvent event) throws Exception {
        String key = (event.getPartitionKey() != null && !event.getPartitionKey().isBlank())
                ? event.getPartitionKey()
                : event.getAggregateId();

        ProducerRecord<String, String> record = new ProducerRecord<>(
                event.getDestination(),
                null,
                key,
                event.getPayloadJson()
        );

        record.headers().add(new RecordHeader("loom-event-id",
                event.getEventId().toString().getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("loom-event-type",
                event.getEventType().getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("loom-aggregate-type",
                event.getAggregateType().getBytes(StandardCharsets.UTF_8)));
        record.headers().add(new RecordHeader("loom-aggregate-id",
                event.getAggregateId().getBytes(StandardCharsets.UTF_8)));

        if (event.getHeadersJson() != null && !event.getHeadersJson().isBlank()) {
            Map<String, String> extraHeaders = objectMapper.readValue(event.getHeadersJson(), headerMapType);
            if (extraHeaders != null) {
                extraHeaders.forEach((k, v) -> {
                    if (k != null && v != null) {
                        record.headers().add(new RecordHeader(k, v.getBytes(StandardCharsets.UTF_8)));
                    }
                });
            }
        }

        kafkaTemplate.send(record).get(sendTimeoutMs, TimeUnit.MILLISECONDS);
    }
}