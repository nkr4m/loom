package com.loom.saga.engine;

import com.loom.common.exception.NonRetryableLoomException;
import com.loom.common.model.SagaEventType;
import com.loom.common.model.SagaNodeState;
import com.loom.saga.api.SagaTask;
import com.loom.saga.model.SagaNode;
import com.loom.saga.repository.SagaNodeStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ThreadLocalRandom;

@Service
public class SagaCompensationEngine {

    private static final Logger log = LoggerFactory.getLogger(SagaCompensationEngine.class);
    private static final int DEFAULT_COMPENSATION_MAX_RETRIES = 3;
    private static final long BASE_COMPENSATION_BACKOFF_MS = 200L;
    private static final long MAX_COMPENSATION_BACKOFF_MS = Duration.ofSeconds(10).toMillis();

    private final SagaNodeStore store;
    private final SagaTaskRegistry taskRegistry;
    private final SagaLeaseManager leaseManager;

    public SagaCompensationEngine(
            SagaNodeStore store,
            SagaTaskRegistry taskRegistry,
            SagaLeaseManager leaseManager) {
        this.store = store;
        this.taskRegistry = taskRegistry;
        this.leaseManager = leaseManager;
    }

    public void compensateSubtree(String ancestorPathKey) {
        log.warn("Initiating bottom-up compensation for subtree: {}", ancestorPathKey);

        List<SagaNode> pendingNodes = store.findDescendantsByStateBottomUp(
                ancestorPathKey, SagaNodeState.PENDING);
        for (SagaNode pending : pendingNodes) {
            boolean aborted = store.abortPendingNode(
                    pending.getPathKey(),
                    "Skipped (never executed) — subtree aborted: " + ancestorPathKey
            );
            if (aborted) {
                log.info("Aborted pending node: {}", pending.getPathKey());
            }
        }

        List<SagaNode> stuckCompensating = store.findDescendantsByStateBottomUp(
                ancestorPathKey, SagaNodeState.COMPENSATING);
        for (SagaNode stuck : stuckCompensating) {
            compensateStuckNode(stuck);
        }

        List<SagaNode> completedNodes = store.findDescendantsByStateBottomUp(
                ancestorPathKey, SagaNodeState.COMPLETED);
        for (SagaNode completed : completedNodes) {
            compensateSingleNode(completed);
        }
    }

    public void abortWorkflow(String rootPathKey) {
        compensateSubtree(rootPathKey);

        String workerId = leaseManager.getWorkerId();
        store.findByPathKey(rootPathKey).ifPresent(root -> {
            if (root.getState() == SagaNodeState.COMPLETED) {
                compensateSingleNode(root);
            } else if (root.getState() == SagaNodeState.COMPENSATING) {
                compensateStuckNode(root);
            } else if (root.getState() == SagaNodeState.PENDING) {
                store.abortPendingNode(rootPathKey, "Manually aborted");
            } else if (root.getState() == SagaNodeState.RUNNING) {
                boolean claimed = store.claimWithLease(
                        rootPathKey,
                        SagaNodeState.RUNNING,
                        SagaNodeState.RUNNING,
                        workerId,
                        leaseManager.computeLeaseExpiry()
                );
                if (claimed || store.stealExpiredLease(
                        rootPathKey,
                        SagaNodeState.RUNNING,
                        workerId,
                        leaseManager.computeLeaseExpiry())) {
                    store.transitionStateWithError(
                            rootPathKey, workerId, SagaNodeState.RUNNING, SagaNodeState.ABORTED, "Manually aborted");
                }
            }
        });
    }

    /**
     * Recovery hook for a node stuck in COMPENSATING. Only proceeds if its lease has expired.
     */
    public void compensateStuckNode(SagaNode node) {
        String pathKey = node.getPathKey();
        String workerId = leaseManager.getWorkerId();
        boolean stolen = store.stealExpiredLease(
                pathKey,
                SagaNodeState.COMPENSATING,
                workerId,
                leaseManager.computeLeaseExpiry()
        );
        if (!stolen) {
            log.debug("Skipping COMPENSATING node [{}] — lease is still held by another worker", pathKey);
            return;
        }

        log.warn("Resuming stuck COMPENSATING node [{}] (lease stolen)", pathKey);
        runCompensationWithLease(node, workerId);
    }

    private void compensateSingleNode(SagaNode node) {
        String pathKey = node.getPathKey();
        String workerId = leaseManager.getWorkerId();
        boolean claimed = store.claimWithLease(
                pathKey,
                SagaNodeState.COMPLETED,
                SagaNodeState.COMPENSATING,
                workerId,
                leaseManager.computeLeaseExpiry()
        );
        if (!claimed) {
            return; // Already compensated or claimed by another rollback pass
        }

        runCompensationWithLease(node, workerId);
    }

    private void runCompensationWithLease(SagaNode node, String workerId) {
        String pathKey = node.getPathKey();
        leaseManager.track(pathKey);
        try {
            executeCompensationWithRetries(node, workerId);
        } finally {
            leaseManager.untrack(pathKey);
        }
    }

    private void executeCompensationWithRetries(SagaNode node, String workerId) {
        String pathKey = node.getPathKey();
        long overallStartMs = System.currentTimeMillis();

        for (int attempt = 0; attempt <= DEFAULT_COMPENSATION_MAX_RETRIES; attempt++) {
            try {
                SagaTask task = taskRegistry.getTask(node.getNodeType());
                log.info("Compensating node [{}] (depth={}, seq={}, attempt={}/{})",
                        pathKey, node.getDepth(), node.getSequenceOrder(),
                        attempt + 1, DEFAULT_COMPENSATION_MAX_RETRIES + 1);

                task.compensate(node);

                long durationMs = System.currentTimeMillis() - overallStartMs;
                boolean transitioned = store.transitionStateWithEvent(
                        pathKey,
                        workerId,
                        SagaNodeState.COMPENSATING,
                        SagaNodeState.COMPENSATED,
                        attempt + 1,
                        null,
                        "{\"durationMs\":" + durationMs + "}"
                );
                if (!transitioned) {
                    log.warn("Fencing rejected COMPENSATED transition for [{}] by worker={}", pathKey, workerId);
                } else {
                    log.info("Compensated node: {} ({}ms)", pathKey, durationMs);
                }
                return;
            } catch (Exception e) {
                String errMsg = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
                boolean nonRetryable = e instanceof NonRetryableLoomException;
                if (nonRetryable || attempt == DEFAULT_COMPENSATION_MAX_RETRIES) {
                    log.error("CRITICAL: Compensation failed for node {} (nonRetryable={})",
                            pathKey, nonRetryable, e);
                    boolean transitioned = store.transitionStateWithEvent(
                            pathKey,
                            workerId,
                            SagaNodeState.COMPENSATING,
                            SagaNodeState.COMPENSATION_FAILED,
                            attempt + 1,
                            "Compensation failed: " + errMsg,
                            null
                    );
                    if (!transitioned) {
                        log.warn("Fencing rejected COMPENSATION_FAILED transition for [{}] by worker={}",
                                pathKey, workerId);
                    }
                    return;
                }

                long expBackoff = Math.min(
                        MAX_COMPENSATION_BACKOFF_MS,
                        BASE_COMPENSATION_BACKOFF_MS * (1L << Math.min(attempt, 30)));
                long jitteredSleepMs = ThreadLocalRandom.current().nextLong(0, expBackoff + 1);

                store.recordEvent(
                        pathKey,
                        SagaEventType.NODE_RETRIED,
                        attempt + 1,
                        "Compensation retry: " + errMsg,
                        "{\"phase\":\"compensation\",\"backoffMs\":" + jitteredSleepMs + "}"
                );

                log.warn("Compensation failed for [{}] (attempt {}/{}). Retrying in {}ms. Cause: {}",
                        pathKey, attempt + 1, DEFAULT_COMPENSATION_MAX_RETRIES + 1, jitteredSleepMs, errMsg);

                try {
                    Thread.sleep(jitteredSleepMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    log.error("Interrupted during compensation backoff for {}; leaving COMPENSATING for recovery",
                            pathKey, ie);
                    return;
                }
            }
        }
    }
}