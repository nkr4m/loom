package com.loom.saga.engine;

import com.loom.common.exception.LoomException;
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

@Service
public class SagaExecutionEngine {

    private static final Logger log = LoggerFactory.getLogger(SagaExecutionEngine.class);
    private static final long MAX_RETRY_BACKOFF_MS = Duration.ofSeconds(30).toMillis();

    private final SagaNodeStore store;
    private final SagaTaskRegistry taskRegistry;
    private final SagaCompensationEngine compensationEngine;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    public SagaExecutionEngine(
            SagaNodeStore store,
            SagaTaskRegistry taskRegistry,
            SagaCompensationEngine compensationEngine) {
        this.store = store;
        this.taskRegistry = taskRegistry;
        this.compensationEngine = compensationEngine;
    }

    public CompletableFuture<Void> processNodeAsync(String pathKey) {
        return CompletableFuture.runAsync(() -> executeNodeSync(pathKey), executor);
    }

    /**
     * Crash recovery entry point: resumes a workflow tree from its root pathKey.
     */
    public CompletableFuture<Void> resumeWorkflow(String rootPathKey) {
        return CompletableFuture.runAsync(() -> {
            SagaNode root = store.findByPathKey(rootPathKey)
                    .orElseThrow(() -> new LoomException("Workflow root not found: " + rootPathKey));

            if (root.getState() == SagaNodeState.COMPLETED || root.getState() == SagaNodeState.ABORTED) {
                log.info("Workflow [{}] is already in terminal state {}. Nothing to resume.",
                        rootPathKey, root.getState());
                return;
            }

            try {
                resumeNodeSync(rootPathKey);
            } catch (Exception e) {
                log.error("Resumed workflow [{}] failed. Ensuring subtree compensation.", rootPathKey, e);
                compensationEngine.compensateSubtree(rootPathKey);
                store.transitionStateWithError(rootPathKey, SagaNodeState.RUNNING, SagaNodeState.ABORTED,
                        e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName());
                throw (e instanceof LoomException le) ? le : new LoomException("Workflow resume failed", e);
            }
        }, executor);
    }

    private void executeNodeSync(String pathKey) {
        SagaNode node = store.findByPathKey(pathKey)
                .orElseThrow(() -> new LoomException("SagaNode not found: " + pathKey));

        // 1. Atomic Fail-Fast Barrier
        boolean claimed = store.transitionState(pathKey, SagaNodeState.PENDING, SagaNodeState.RUNNING);
        if (!claimed) {
            log.debug("Node [{}] already claimed or not PENDING (current={}). Skipping.",
                    pathKey, node.getState());
            return;
        }

        runClaimedNode(node);
    }

    private void runClaimedNode(SagaNode node) {
        String pathKey = node.getPathKey();

        // 2. Execute forward business logic with bulkhead + jittered retries
        TaskResult result;
        try {
            result = executeWithRetries(node);
        } catch (Exception e) {
            handleForwardFailure(node, e);
            return;
        }

        // 3. Execute dynamic child batch (if any)
        if (result != null && result.hasChildren()) {
            try {
                processChildren(node, result.children(), result.batchPolicy());
            } catch (Exception e) {
                handleChildBatchFailure(node, e);
                return;
            }
        }

        // 4. Mark COMPLETED atomically
        store.transitionState(pathKey, SagaNodeState.RUNNING, SagaNodeState.COMPLETED);
        log.info("Completed node [{}]", pathKey);
    }

    private void resumeNodeSync(String pathKey) {
        SagaNode node = store.findByPathKey(pathKey)
                .orElseThrow(() -> new LoomException("SagaNode missing during recovery: " + pathKey));

        switch (node.getState()) {
            case COMPLETED -> log.debug("Recovery skipping already COMPLETED node [{}]", pathKey);

            case PENDING -> executeNodeSync(pathKey);

            case RUNNING -> {
                List<SagaNode> existingChildren = store.findDirectChildren(node);
                if (existingChildren.isEmpty()) {
                    // Leaf node OR parent that crashed before persisting children.
                    // Re-run directly (relies on task idempotency).
                    log.info("Recovery re-executing stuck RUNNING node [{}] (no children persisted)", pathKey);
                    runClaimedNode(node);
                } else {
                    // Parent already persisted children before crash — do NOT re-run parent.execute().
                    log.info("Recovery resuming {} persisted children for RUNNING parent [{}]",
                            existingChildren.size(), pathKey);
                    try {
                        List<CompletableFuture<Void>> futures = existingChildren.stream()
                                .filter(c -> c.getState() != SagaNodeState.COMPLETED)
                                .map(c -> CompletableFuture.runAsync(() -> resumeNodeSync(c.getPathKey()), executor))
                                .toList();
                        awaitAllAndPropagateFirstFailure(futures);
                    } catch (Exception e) {
                        handleChildBatchFailure(node, e);
                        return;
                    }
                    store.transitionState(pathKey, SagaNodeState.RUNNING, SagaNodeState.COMPLETED);
                    log.info("Recovery completed parent node [{}]", pathKey);
                }
            }

            case FAILED -> {
                if (node.getFailurePolicy() == FailurePolicy.IGNORE_AND_PROCEED) {
                    log.warn("Recovery skipping FAILED node [{}] with IGNORE_AND_PROCEED", pathKey);
                    return;
                }
                throw new LoomException("Node [" + pathKey + "] was already FAILED before crash");
            }

            case ABORTED -> throw new LoomException("Node [" + pathKey + "] was already ABORTED");

            default -> {
                log.warn("Recovery encountered state {} on [{}]. Triggering subtree compensation.",
                        node.getState(), pathKey);
                compensationEngine.compensateSubtree(pathKey);
            }
        }
    }

    private TaskResult executeWithRetries(SagaNode node) {
        SagaTask task = taskRegistry.getTask(node.getNodeType());
        int maxRetries = task.maxRetries();
        long baseDelayMs = task.initialBackoff().toMillis();

        for (int attempt = 0; attempt <= maxRetries; attempt++) {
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
            } catch (Exception ex) {
                if (attempt == maxRetries) {
                    throw (ex instanceof RuntimeException re) ? re : new LoomException(ex.getMessage(), ex);
                }

                String errMsg = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
                store.recordRetryAttempt(node.getPathKey(), errMsg);

                long expBackoff = Math.min(MAX_RETRY_BACKOFF_MS, baseDelayMs * (1L << attempt));
                long jitteredSleepMs = ThreadLocalRandom.current().nextLong(0, expBackoff + 1);

                log.warn("Node [{}] failed (attempt {}/{}). Retrying in {}ms. Cause: {}",
                        node.getPathKey(), attempt + 1, maxRetries + 1, jitteredSleepMs, errMsg);

                sleepUninterruptibly(jitteredSleepMs);
            }
        }
        throw new IllegalStateException("Unreachable retry state for node " + node.getPathKey());
    }

    private void processChildren(SagaNode parent, List<SagaNode> children, BatchPolicy policy) {
        // Persist in a short, isolated transaction before fanning out
        store.saveAll(children);
        log.info("Fanning out {} children for [{}] using mode={}",
                children.size(), parent.getPathKey(), policy.mode());

        switch (policy.mode()) {
            case SEQUENTIAL -> executeSequential(children);
            case PARALLEL -> executeParallel(children);
            case PARALLEL_BOUNDED -> executeBounded(children, policy.maxConcurrency());
        }
    }

    private void executeSequential(List<SagaNode> children) {
        for (SagaNode child : children) {
            executeNodeSync(child.getPathKey());
        }
    }

    private void executeParallel(List<SagaNode> children) {
        List<CompletableFuture<Void>> futures = children.stream()
                .map(child -> processNodeAsync(child.getPathKey()))
                .toList();
        awaitAllAndPropagateFirstFailure(futures);
    }

    private void executeBounded(List<SagaNode> children, int maxInFlight) {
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
                        return; // Leave PENDING; compensation engine will mark ABORTED
                    }
                    executeNodeSync(child.getPathKey());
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

    /**
     * Waits for all launched sibling futures to settle before throwing, ensuring no
     * in-flight sibling completes after compensation has already started.
     */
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

    private void handleForwardFailure(SagaNode node, Exception e) {
        String error = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
        store.transitionStateWithError(node.getPathKey(), SagaNodeState.RUNNING, SagaNodeState.FAILED, error);
        log.error("Node [{}] permanently FAILED after retries: {}", node.getPathKey(), error);

        if (node.getFailurePolicy() == FailurePolicy.IGNORE_AND_PROCEED) {
            log.warn("Node [{}] has policy IGNORE_AND_PROCEED. Continuing parent batch.", node.getPathKey());
            return;
        }

        throw new LoomException("Node failed [" + node.getPathKey() + "]: " + error, e);
    }

    private void handleChildBatchFailure(SagaNode parent, Exception e) {
        String error = e.getMessage() != null ? e.getMessage() : e.getClass().getSimpleName();
        log.warn("Child batch failed under [{}]. Running bottom-up compensation.", parent.getPathKey());

        // Roll back all completed descendants & abort pending descendants under this parent
        compensationEngine.compensateSubtree(parent.getPathKey());

        // Mark this parent ABORTED
        store.transitionStateWithError(parent.getPathKey(), SagaNodeState.RUNNING, SagaNodeState.ABORTED, error);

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