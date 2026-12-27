package com.loom.saga.engine;

import com.loom.common.exception.LoomException;
import com.loom.common.exception.NonRetryableLoomException;
import com.loom.common.model.BatchPolicy;
import com.loom.common.model.FailurePolicy;
import com.loom.common.model.SagaNodeState;
import com.loom.saga.api.SagaTask;
import com.loom.saga.api.TaskResult;
import com.loom.saga.model.SagaNode;
import com.loom.saga.repository.SagaNodeStore;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

@Service
public class SagaExecutionEngine {

    private static final Logger log = LoggerFactory.getLogger(SagaExecutionEngine.class);
    private static final long MAX_RETRY_BACKOFF_MS = Duration.ofSeconds(30).toMillis();

    private final SagaNodeStore store;
    private final SagaTaskRegistry taskRegistry;
    private final SagaCompensationEngine compensationEngine;
    private final SagaLeaseManager leaseManager;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    public SagaExecutionEngine(
            SagaNodeStore store,
            SagaTaskRegistry taskRegistry,
            SagaCompensationEngine compensationEngine,
            SagaLeaseManager leaseManager) {
        this.store = store;
        this.taskRegistry = taskRegistry;
        this.compensationEngine = compensationEngine;
        this.leaseManager = leaseManager;
    }

    public CompletableFuture<Void> processNodeAsync(String pathKey) {
        return CompletableFuture.runAsync(() -> executeNodeSync(pathKey), executor);
    }

    /**
     * Crash recovery entry point: resumes a workflow tree from its root pathKey.
     * Expects the caller (such as SagaRecoverySweeper) to have already fenced the root lease.
     */
    public CompletableFuture<Void> resumeWorkflow(String rootPathKey) {
        return CompletableFuture.runAsync(() -> {
            SagaNode root = store.findByPathKey(rootPathKey)
                    .orElseThrow(() -> new LoomException("Workflow root not found: " + rootPathKey));

            if (root.getState() == SagaNodeState.COMPLETED
                    || root.getState() == SagaNodeState.ABORTED
                    || root.getState() == SagaNodeState.COMPENSATED
                    || root.getState() == SagaNodeState.COMPENSATION_FAILED) {
                log.info("Workflow [{}] is already in terminal state {}. Nothing to resume.",
                        rootPathKey, root.getState());
                return;
            }

            String workerId = leaseManager.getWorkerId();
            try {
                resumeNodeSync(rootPathKey, true);
            } catch (Exception e) {
                log.error("Resumed workflow [{}] failed. Ensuring subtree compensation.", rootPathKey, e);
                compensationEngine.compensateSubtree(rootPathKey);

                SagaNode latest = store.findByPathKey(rootPathKey).orElse(root);
                if (!workerId.equals(latest.getLockedBy())) {
                    log.warn("Skipping terminal transition for [{}] — worker={} no longer owns lease (owner={})",
                            rootPathKey, workerId, latest.getLockedBy());
                    throw (e instanceof LoomException le) ? le : new LoomException("Workflow resume failed", e);
                }

                String error = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
                if (latest.getState() == SagaNodeState.RUNNING) {
                    store.transitionStateWithError(rootPathKey, workerId,
                            SagaNodeState.RUNNING, SagaNodeState.ABORTED, error);
                } else if (latest.getState() == SagaNodeState.COMPENSATING) {
                    store.transitionStateWithError(rootPathKey, workerId,
                            SagaNodeState.COMPENSATING, SagaNodeState.COMPENSATION_FAILED, error);
                }
                throw (e instanceof LoomException le) ? le : new LoomException("Workflow resume failed", e);
            }
        }, executor);
    }

    private void executeNodeSync(String pathKey) {
        SagaNode node = store.findByPathKey(pathKey)
                .orElseThrow(() -> new LoomException("SagaNode not found: " + pathKey));

        String workerId = leaseManager.getWorkerId();
        boolean claimed = store.claimWithLease(
                pathKey,
                SagaNodeState.PENDING,
                SagaNodeState.RUNNING,
                workerId,
                leaseManager.computeLeaseExpiry());
        if (!claimed) {
            log.debug("Node [{}] already claimed or not PENDING (current={}). Skipping.",
                    pathKey, node.getState());
            return;
        }

        SagaNode claimedNode = store.findByPathKey(pathKey).orElse(node);
        leaseManager.track(pathKey);
        try {
            runClaimedNode(claimedNode, workerId);
        } finally {
            leaseManager.untrack(pathKey);
        }
    }

    private void runClaimedNode(SagaNode node, String workerId) {
        String pathKey = node.getPathKey();
        long startMs = System.currentTimeMillis();
        int[] attemptRef = { Math.max(1, node.getRetryCount() + 1) };

        TaskResult result;
        try {
            result = executeWithRetries(node, workerId, attemptRef);
        } catch (Exception e) {
            handleForwardFailure(node, workerId, attemptRef[0], e);
            return;
        }

        if (result != null && result.hasChildren()) {
            try {
                processChildren(node, workerId, result.children(), result.batchPolicy());
            } catch (Exception e) {
                handleChildBatchFailure(node, workerId, e);
                return;
            }
        }

        long durationMs = System.currentTimeMillis() - startMs;
        String outputJson = result != null ? result.outputJson() : null;
        boolean completed = store.completeNode(
                pathKey,
                workerId,
                attemptRef[0],
                outputJson,
                "{\"durationMs\":" + durationMs + "}");
        if (!completed) {
            log.warn("Fencing rejected completion for [{}] by worker={}; lease no longer owned",
                    pathKey, workerId);
            return;
        }
        log.info("Completed node [{}] ({}ms)", pathKey, durationMs);
    }

    private void resumeNodeSync(String pathKey, boolean leaseAlreadyOwned) {
        SagaNode node = store.findByPathKey(pathKey)
                .orElseThrow(() -> new LoomException("SagaNode missing during recovery: " + pathKey));

        switch (node.getState()) {
            case COMPLETED -> log.debug("Recovery skipping already COMPLETED node [{}]", pathKey);

            case PENDING -> executeNodeSync(pathKey);

            case RUNNING -> {
                String workerId = leaseManager.getWorkerId();
                boolean ownsLease = leaseAlreadyOwned && workerId.equals(node.getLockedBy());
                if (!ownsLease) {
                    boolean stolen = store.stealExpiredLease(
                            pathKey,
                            SagaNodeState.RUNNING,
                            workerId,
                            leaseManager.computeLeaseExpiry());
                    if (!stolen) {
                        log.debug("Recovery skipping RUNNING node [{}] — lease is still active on another worker", pathKey);
                        return;
                    }
                    node = store.findByPathKey(pathKey).orElse(node);
                }

                leaseManager.track(pathKey);
                try {
                    List<SagaNode> existingChildren = store.findDirectChildren(node);
                    if (existingChildren.isEmpty()) {
                        log.info("Recovery re-executing stuck RUNNING node [{}] (lease owned by {})",
                                pathKey, workerId);
                        runClaimedNode(node, workerId);
                    } else {
                        BatchPolicy policy = node.resolveBatchPolicy();
                        List<SagaNode> incomplete = existingChildren.stream()
                                .filter(c -> c.getState() != SagaNodeState.COMPLETED)
                                .toList();

                        log.info("Recovery resuming {}/{} incomplete children for RUNNING parent [{}] using mode={}",
                                incomplete.size(), existingChildren.size(), pathKey, policy.mode());

                        long startMs = System.currentTimeMillis();
                        try {
                            dispatchChildren(incomplete, policy, childKey -> resumeNodeSync(childKey, false));
                        } catch (Exception e) {
                            handleChildBatchFailure(node, workerId, e);
                            return;
                        }
                        long durationMs = System.currentTimeMillis() - startMs;
                        boolean transitioned = store.transitionStateWithEvent(
                                pathKey,
                                workerId,
                                SagaNodeState.RUNNING,
                                SagaNodeState.COMPLETED,
                                null,
                                "Completed after recovery",
                                "{\"durationMs\":" + durationMs + "}");
                        if (!transitioned) {
                            log.warn("Fencing rejected recovery completion for [{}] by worker={}",
                                    pathKey, workerId);
                            return;
                        }
                        log.info("Recovery completed parent node [{}] ({}ms)", pathKey, durationMs);
                    }
                } finally {
                    leaseManager.untrack(pathKey);
                }
            }

            case FAILED -> {
                if (node.getFailurePolicy() == FailurePolicy.ABORT_WORKFLOW) {
                    throw new WorkflowAbortException(
                            "Node [" + pathKey + "] was FAILED with ABORT_WORKFLOW before crash");
                }
                if (node.getFailurePolicy() == FailurePolicy.IGNORE_AND_PROCEED) {
                    log.warn("Recovery skipping FAILED node [{}] with IGNORE_AND_PROCEED", pathKey);
                    return;
                }
                throw new LoomException("Node [" + pathKey + "] was already FAILED before crash");
            }

            case COMPENSATING -> {
                log.warn("Recovery finishing stuck COMPENSATING node [{}].", pathKey);
                compensationEngine.compensateSubtree(pathKey);
                compensationEngine.compensateStuckNode(node);
                throw new LoomException("Node [" + pathKey + "] was COMPENSATING before crash");
            }

            case COMPENSATED -> {
                if (node.getFailurePolicy() == FailurePolicy.IGNORE_AND_PROCEED) {
                    log.warn("Recovery skipping COMPENSATED node [{}] with IGNORE_AND_PROCEED", pathKey);
                    return;
                }
                throw new LoomException("Node [" + pathKey + "] was already COMPENSATED before crash");
            }

            case COMPENSATION_FAILED -> throw new LoomException(
                    "Node [" + pathKey + "] is in COMPENSATION_FAILED and requires manual intervention");

            case ABORTED -> throw new LoomException("Node [" + pathKey + "] was already ABORTED");
        }
    }

    private TaskResult executeWithRetries(SagaNode node, String workerId, int[] attemptRef) {
        SagaTask task = taskRegistry.getTask(node.getNodeType());
        int maxRetries = node.getMaxRetries();
        int startAttempt = Math.max(0, node.getRetryCount());
        long baseDelayMs = task.initialBackoff().toMillis();

        if (startAttempt > maxRetries) {
            attemptRef[0] = startAttempt;
            throw new LoomException(
                    "Node [" + node.getPathKey() + "] already exhausted max retries (" + maxRetries + ")");
        }

        for (int attempt = startAttempt; attempt <= maxRetries; attempt++) {
            attemptRef[0] = attempt + 1;
            try {
                taskRegistry.acquireBulkhead(node.getNodeType(), task.bulkheadTimeout());
                try {
                    log.info("Executing node [{}] (type={}, attempt={}/{})",
                            node.getPathKey(), node.getNodeType(), attempt + 1, maxRetries + 1);
                    return task.execute(node);
                } finally {
                    taskRegistry.releaseBulkhead(node.getNodeType());
                }
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                throw new LoomException("Interrupted while executing node " + node.getPathKey(), ie);
            } catch (NonRetryableLoomException nre) {
                log.warn("Node [{}] threw NonRetryableLoomException. Skipping remaining retries.",
                        node.getPathKey());
                throw nre;
            } catch (Exception ex) {
                if (attempt == maxRetries) {
                    throw (ex instanceof RuntimeException re) ? re : new LoomException(ex.getMessage(), ex);
                }

                String errMsg = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
                long expBackoff = Math.min(MAX_RETRY_BACKOFF_MS, baseDelayMs * (1L << Math.min(attempt, 30)));
                long jitteredSleepMs = ThreadLocalRandom.current().nextLong(0, expBackoff + 1);

                boolean recorded = store.recordRetryAttempt(
                        node.getPathKey(), workerId, attempt + 1, jitteredSleepMs, errMsg);
                if (!recorded) {
                    throw new LoomException("Lost lease during retry recording for " + node.getPathKey());
                }

                log.warn("Node [{}] failed (attempt {}/{}). Retrying in {}ms. Cause: {}",
                        node.getPathKey(), attempt + 1, maxRetries + 1, jitteredSleepMs, errMsg);

                sleepUninterruptibly(jitteredSleepMs);
            }
        }
        throw new IllegalStateException("Unreachable retry state for node " + node.getPathKey());
    }

    private void processChildren(SagaNode parent, String workerId, List<SagaNode> children, BatchPolicy policy) {
        List<SagaNode> savedChildren = store.saveChildrenWithPolicy(
                parent.getPathKey(), workerId, children, policy);
        if (savedChildren.isEmpty()) {
            log.warn("Fencing rejected batch persistence for [{}] by worker={}; skipping fan-out",
                    parent.getPathKey(), workerId);
            return;
        }

        log.info("Fanning out {} children for [{}] using mode={}",
                savedChildren.size(), parent.getPathKey(), policy.mode());

        dispatchChildren(savedChildren, policy, this::executeNodeSync);
    }

    private void dispatchChildren(List<SagaNode> children, BatchPolicy policy, Consumer<String> runner) {
        if (children.isEmpty()) {
            return;
        }
        switch (policy.mode()) {
            case SEQUENTIAL -> executeSequential(children, runner);
            case PARALLEL -> executeParallel(children, runner);
            case PARALLEL_BOUNDED -> executeBounded(children, policy.maxConcurrency(), runner);
        }
    }

    private void executeSequential(List<SagaNode> children, Consumer<String> runner) {
        for (SagaNode child : children) {
            runner.accept(child.getPathKey());
        }
    }

    private void executeParallel(List<SagaNode> children, Consumer<String> runner) {
        List<CompletableFuture<Void>> futures = children.stream()
                .map(child -> CompletableFuture.runAsync(() -> runner.accept(child.getPathKey()), executor))
                .toList();
        awaitAllAndPropagateFirstFailure(futures);
    }

    private void executeBounded(List<SagaNode> children, int maxInFlight, Consumer<String> runner) {
        Semaphore batchWindow = new Semaphore(maxInFlight, true);
        AtomicBoolean batchAborted = new AtomicBoolean(false);
        List<CompletableFuture<Void>> futures = new ArrayList<>(children.size());

        for (SagaNode child : children) {
            CompletableFuture<Void> future = CompletableFuture.runAsync(() -> {
                try {
                    batchWindow.acquire();
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    throw new LoomException("Interrupted waiting for batch window", ie);
                }

                try {
                    if (batchAborted.get()) {
                        return;
                    }
                    runner.accept(child.getPathKey());
                } catch (RuntimeException ex) {
                    batchAborted.set(true);
                    throw ex;
                } finally {
                    batchWindow.release();
                }
            }, executor);

            futures.add(future);
        }

        awaitAllAndPropagateFirstFailure(futures);
    }

    private void awaitAllAndPropagateFirstFailure(List<CompletableFuture<Void>> futures) {
        Throwable firstFailure = null;
        for (CompletableFuture<Void> future : futures) {
            try {
                future.join();
            } catch (CompletionException ce) {
                if (firstFailure == null) {
                    firstFailure = ce.getCause() != null ? ce.getCause() : ce;
                }
            }
        }
        if (firstFailure != null) {
            if (firstFailure instanceof LoomException le) {
                throw le;
            }
            throw new LoomException("Child batch failed: " + firstFailure.getMessage(), firstFailure);
        }
    }

    private void handleForwardFailure(SagaNode node, String workerId, int attempt, Exception e) {
        String error = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
        boolean transitioned = store.transitionStateWithEvent(
                node.getPathKey(),
                workerId,
                SagaNodeState.RUNNING,
                SagaNodeState.FAILED,
                attempt,
                error,
                null);
        if (!transitioned) {
            log.warn("Fencing rejected FAILED transition for [{}] by worker={}; skipping abort/rollback",
                    node.getPathKey(), workerId);
            return;
        }
        log.error("Node [{}] permanently FAILED after attempt {}: {}", node.getPathKey(), attempt, error);

        if (node.getFailurePolicy() == FailurePolicy.ABORT_WORKFLOW) {
            throw new WorkflowAbortException("Workflow abort triggered by [" + node.getPathKey() + "]: " + error, e);
        }

        if (node.getFailurePolicy() == FailurePolicy.IGNORE_AND_PROCEED) {
            log.warn("Node [{}] has policy IGNORE_AND_PROCEED. Continuing parent batch.", node.getPathKey());
            return;
        }

        throw new LoomException("Node failed [" + node.getPathKey() + "]: " + error, e);
    }

    private void handleChildBatchFailure(SagaNode parent, String workerId, Exception e) {
        String error = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
        log.warn("Child batch failed under [{}]. Running bottom-up compensation.", parent.getPathKey());

        compensationEngine.compensateSubtree(parent.getPathKey());
        boolean aborted = store.transitionStateWithError(
                parent.getPathKey(), workerId, SagaNodeState.RUNNING, SagaNodeState.ABORTED, error);
        if (!aborted) {
            log.warn("Fencing rejected ABORTED transition for [{}] by worker={}",
                    parent.getPathKey(), workerId);
            return;
        }

        boolean abortWorkflow = WorkflowAbortException.isPresentIn(e)
                || parent.getFailurePolicy() == FailurePolicy.ABORT_WORKFLOW;
        if (abortWorkflow) {
            throw (e instanceof WorkflowAbortException wae)
                    ? wae
                    : new WorkflowAbortException("Workflow abort triggered at [" + parent.getPathKey() + "]: " + error,
                            e);
        }

        if (parent.getFailurePolicy() == FailurePolicy.IGNORE_AND_PROCEED) {
            log.warn("Parent [{}] has policy IGNORE_AND_PROCEED. Containing rollback at this subtree.",
                    parent.getPathKey());
            return;
        }

        throw new LoomException("Subtree aborted [" + parent.getPathKey() + "]: " + error, e);
    }

    private void sleepUninterruptibly(long millis) {
        if (millis <= 0) {
            return;
        }
        try {
            Thread.sleep(millis);
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            throw new LoomException("Interrupted during retry backoff", ie);
        }
    }

    @PreDestroy
    public void shutdown() {
        executor.close();
    }
}