package com.loom.saga.model;

import com.loom.common.model.SagaEventType;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.Table;

import java.time.Instant;

@Entity
@Table(name = "saga_node_event", indexes = {
    @Index(name = "idx_saga_event_root_id", columnList = "root_path_key, id"),
    @Index(name = "idx_saga_event_path_id", columnList = "path_key, id")
})
public class SagaNodeEvent {

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Column(name = "root_path_key", nullable = false, updatable = false, length = 255)
    private String rootPathKey;

    @Column(name = "path_key", nullable = false, updatable = false, length = 512)
    private String pathKey;

    @Enumerated(EnumType.STRING)
    @Column(name = "event_type", nullable = false, updatable = false, length = 64)
    private SagaEventType eventType;

    @Column(name = "attempt", updatable = false)
    private Integer attempt;

    @Column(name = "message", updatable = false, columnDefinition = "TEXT")
    private String message;

    @Column(name = "metadata_json", updatable = false, columnDefinition = "TEXT")
    private String metadataJson;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    protected SagaNodeEvent() {
        // Required by JPA
    }

    public SagaNodeEvent(
            String rootPathKey,
            String pathKey,
            SagaEventType eventType,
            Integer attempt,
            String message,
            String metadataJson,
            Instant createdAt) {
        this.rootPathKey = rootPathKey;
        this.pathKey = pathKey;
        this.eventType = eventType;
        this.attempt = attempt;
        this.message = message;
        this.metadataJson = metadataJson;
        this.createdAt = createdAt;
    }

    public Long getId() { return id; }

    public String getRootPathKey() { return rootPathKey; }

    public String getPathKey() { return pathKey; }

    public SagaEventType getEventType() { return eventType; }

    public Integer getAttempt() { return attempt; }

    public String getMessage() { return message; }

    public String getMetadataJson() { return metadataJson; }

    public Instant getCreatedAt() { return createdAt; }
}