package com.loom.common.model;

public enum SagaNodeState {
    PENDING,             // Persisted, awaiting execution
    RUNNING,             // Claimed atomically by a worker virtual thread
    COMPLETED,           // Forward execution (and all children) succeeded
    FAILED,              // Forward execution threw an exception after exhausting retries
    COMPENSATING,        // Currently executing rollback logic
    COMPENSATED,         // Rollback completed successfully
    COMPENSATION_FAILED, // Rollback failed after exhausting retries (requires manual intervention)
    ABORTED;             // Cancelled before starting, or aborted due to a sibling/child failure

    public boolean isTerminal() {
        return this == COMPLETED
                || this == FAILED
                || this == COMPENSATED
                || this == COMPENSATION_FAILED
                || this == ABORTED;
    }

    public boolean requiresCompensation() {
        return this == COMPLETED;
    }
}