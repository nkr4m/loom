package com.loom.saga.model;

import com.loom.common.model.BatchPolicy;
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
    @Index(name = "idx_saga_depth_state", columnList = "depth, state"),
    @Index(name = "idx_saga_state_lease", columnList = "state, lease_expires_at")
})
public class SagaNode {

    public static final String PATH_DELIMITER = "::";

    @Id
    @GeneratedValue(strategy = GenerationType.IDENTITY)
    private Long id;

    @Version
    private Long version;

    @Column(name = "path_key", nullable = false, unique = true, length = 512)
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

    @Column(name = "batch_mode", length = 32)
    private String batchMode;

    @Column(name = "max_concurrency")
    private Integer maxConcurrency;

    @Column(name = "retry_count", nullable = false)
    private int retryCount;

    @Column(name = "max_retries", nullable = false)
    private int maxRetries;

    @Column(name = "locked_by", length = 128)
    private String lockedBy;

    @Column(name = "lease_expires_at")
    private Instant leaseExpiresAt;

    @Column(name = "payload_json", columnDefinition = "TEXT")
    private String payload;

    @Column(name = "created_at", nullable = false, updatable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    @Column(name = "idempotency_key", unique = true, length = 256)
    private String idempotencyKey;

    @Column(name = "output_json", columnDefinition = "TEXT")
    private String outputJson;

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

    @Transient
    public String resolveParentPathKey() {
        if (this.depth == 0 || this.pathKey == null) {
            return null;
        }
        int lastDelimiter = this.pathKey.lastIndexOf(PATH_DELIMITER);
        return lastDelimiter > 0 ? this.pathKey.substring(0, lastDelimiter) : null;
    }

    @Transient
    public String resolveRootPathKey() {
        return extractRootPathKey(this.pathKey);
    }

    @Transient
    public BatchPolicy resolveBatchPolicy() {
        if (this.batchMode == null) {
            return BatchPolicy.parallel();
        }
        return switch (this.batchMode) {
            case "SEQUENTIAL" -> BatchPolicy.sequential();
            case "PARALLEL_BOUNDED" -> BatchPolicy.bounded(
                    this.maxConcurrency != null && this.maxConcurrency > 0 ? this.maxConcurrency : 1);
            default -> BatchPolicy.parallel();
        };
    }

    public static String extractRootPathKey(String pathKey) {
        if (pathKey == null) {
            return null;
        }
        int first = pathKey.indexOf(PATH_DELIMITER);
        if (first == -1) {
            return pathKey;
        }
        int second = pathKey.indexOf(PATH_DELIMITER, first + PATH_DELIMITER.length());
        return second == -1 ? pathKey : pathKey.substring(0, second);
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

    public String getBatchMode() { return batchMode; }

    public Integer getMaxConcurrency() { return maxConcurrency; }

    public int getRetryCount() { return retryCount; }

    public int getMaxRetries() { return maxRetries; }

    public String getLockedBy() { return lockedBy; }

    public Instant getLeaseExpiresAt() { return leaseExpiresAt; }

    public String getPayload() { return payload; }

    public void setPayload(String payload) { this.payload = payload; }

    public Instant getCreatedAt() { return createdAt; }

    public Instant getUpdatedAt() { return updatedAt; }

    public String getIdempotencyKey() { return idempotencyKey; }

    public void setIdempotencyKey(String idempotencyKey) { this.idempotencyKey = idempotencyKey; }

    public String getOutputJson() { return outputJson; }

    public void setOutputJson(String outputJson) { this.outputJson = outputJson; }
}