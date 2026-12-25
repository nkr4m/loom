package com.loom.common.model;

public enum SagaNodeState {
    PENDING,       // Persisted, awaiting execution
    RUNNING,       // Claimed atomically by a worker virtual thread
    COMPLETED,     // Forward execution (and all children) succeeded
    FAILED,        // Forward execution threw an exception after exhausting retries
    COMPENSATING,  // Currently executing rollback logic
    COMPENSATED,   // Rollback completed successfully
    ABORTED;       // Cancelled before starting, or aborted due to a sibling/child failure

    public boolean isTerminal() {
        return this == COMPLETED || this == FAILED || this == COMPENSATED || this == ABORTED;
    }

    public boolean requiresCompensation() {
        return this == COMPLETED;
    }
}