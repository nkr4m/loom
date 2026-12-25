package com.loom.saga.model;

import com.loom.common.model.FailurePolicy;
import com.loom.common.model.SagaNodeState;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.GeneratedValue;
import jakarta.persistence.GenerationType;
import jakarta.persistence.Id;
import jakarta.persistence.Index;
import jakarta.persistence.PreUpdate;
import jakarta.persistence.Table;
import jakarta.persistence.Transient;
import jakarta.persistence.Version;

import java.time.Instant;

@Entity
@Table(name = "saga_node", indexes = {
    @Index(name = "idx_saga_path_key", columnList = "path_key", unique = true),
    @Index(name = "idx_saga_depth_state", columnList = "depth, state")
})
public class SagaNode {

    public static final String PATH_DELIMITER = "::";

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Version
    private Long version;

    @Column(name = "path_key", nullable = false, unique = true)
    private String pathKey;

    @Column(name = "node_type", nullable = false)
    private String nodeType;

    @Column(name = "depth", nullable = false)
    private int depth;

    @Column(name = "sequence_order", nullable = false)
    private int sequenceOrder;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false)
    private SagaNodeState state;

    @Enumerated(EnumType.STRING)
    @Column(name = "failure_policy", nullable = false)
    private FailurePolicy failurePolicy;

    @Column(name = "retry_count", nullable = false)
    private int retryCount;

    @Column(name = "max_retries", nullable = false)
    private int maxRetries;

    @Column(name = "payload_json", columnDefinition = "TEXT")
    private String payload;

    @Column(name = "error_message", columnDefinition = "TEXT")
    private String errorMessage;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected SagaNode() {
        // Required by JPA
    }

    public SagaNode(
            String pathKey,
            String nodeType,
            int depth,
            int sequenceOrder,
            FailurePolicy failurePolicy,
            int maxRetries,
            String payload) {
        this.pathKey = pathKey;
        this.nodeType = nodeType;
        this.depth = Math.max(0, depth);
        this.sequenceOrder = Math.max(0, sequenceOrder);
        this.state = SagaNodeState.PENDING;
        this.failurePolicy = failurePolicy != null ? failurePolicy : FailurePolicy.ABORT_PARENT;
        this.retryCount = 0;
        this.maxRetries = Math.max(0, maxRetries);
        this.payload = payload;
        Instant now = Instant.now();
        this.createdAt = now;
        this.updatedAt = now;
    }

    @PreUpdate
    protected void onUpdate() {
        this.updatedAt = Instant.now();
    }

    /**
     * Derives the immediate parent's pathKey from this node's materialized path.
     * Returns null if this node is the root (depth == 0).
     */
    @Transient
    public String resolveParentPathKey() {
        if (this.depth == 0 || this.pathKey == null) {
            return null;
        }
        int lastDelimiter = this.pathKey.lastIndexOf(PATH_DELIMITER);
        return lastDelimiter > 0 ? this.pathKey.substring(0, lastDelimiter) : null;
    }

    // --- Getters & Setters ---

    public Long getId() { return id; }

    public Long getVersion() { return version; }

    public String getPathKey() { return pathKey; }

    public String getNodeType() { return nodeType; }

    public int getDepth() { return depth; }

    public int getSequenceOrder() { return sequenceOrder; }

    public SagaNodeState getState() { return state; }

    public void setState(SagaNodeState state) { this.state = state; }

    public FailurePolicy getFailurePolicy() { return failurePolicy; }

    public int getRetryCount() { return retryCount; }

    public int getMaxRetries() { return maxRetries; }

    public String getPayload() { return payload; }

    public void setPayload(String payload) { this.payload = payload; }

    public String getErrorMessage() { return errorMessage; }

    public void setErrorMessage(String errorMessage) { this.errorMessage = errorMessage; }

    public Instant getCreatedAt() { return createdAt; }

    public Instant getUpdatedAt() { return updatedAt; }
}