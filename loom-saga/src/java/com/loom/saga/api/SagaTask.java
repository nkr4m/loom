package com.loom.saga.api;

import com.loom.common.model.FailurePolicy;
import com.loom.saga.model.SagaNode;
import java.time.Duration;

public interface SagaTask {

    /**
     * Unique task identifier matching SagaNode.nodeType (e.g., "CHARGE_PAYMENT").
     */
    String getNodeType();

    /**
     * Task-level bulkhead: maximum concurrent executions of this task type across all workflows.
     * Defaults to unbounded (Integer.MAX_VALUE). Override to protect rate-limited downstream APIs.
     */
    default int maxConcurrency() {
        return Integer.MAX_VALUE;
    }

    /**
     * Maximum number of retries after the initial attempt fails.
     * Override to 0 for non-retryable tasks.
     */
    default int maxRetries() {
        return 3;
    }

    /**
     * Base delay for exponential backoff with full jitter.
     */
    default Duration initialBackoff() {
        return Duration.ofMillis(200);
    }

    /**
     * Maximum time a virtual thread will wait to acquire a bulkhead permit before failing fast.
     */
    default Duration bulkheadTimeout() {
        return Duration.ofSeconds(10);
    }

    /**
     * What the engine should do if this node exhausts all retries.
     */
    default FailurePolicy failurePolicy() {
        return FailurePolicy.COMPENSATE;
    }

    /**
     * Forward business logic for a single node.
     * Return TaskResult.complete() for leaf tasks, or use SagaNodeBuilder.buildResult() to fan out.
     */
    TaskResult execute(SagaNode node) throws Exception;

    /**
     * Rollback logic executed if this node completed and a sibling or descendant later fails.
     * Default no-op allows pure fan-out router tasks to omit boilerplate.
     */
    default void compensate(SagaNode node) throws Exception {
        // No-op by default for pure router/orchestrator nodes
    }
}