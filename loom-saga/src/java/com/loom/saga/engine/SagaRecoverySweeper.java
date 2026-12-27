package com.loom.saga.engine;

import com.loom.common.model.SagaNodeState;
import com.loom.saga.model.SagaNode;
import com.loom.saga.repository.SagaNodeStore;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;

@Service
@ConditionalOnProperty(
        prefix = "loom.recovery",
        name = "enabled",
        havingValue = "true",
        matchIfMissing = true
)
public class SagaRecoverySweeper {

    private static final Logger log = LoggerFactory.getLogger(SagaRecoverySweeper.class);

    private final SagaNodeStore store;
    private final SagaLeaseManager leaseManager;
    private final SagaExecutionEngine executionEngine;
    private final int batchSize;
    private final Semaphore recoveryPermits;
    private final Set<String> inFlightRecoveries = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);

    public SagaRecoverySweeper(
            SagaNodeStore store,
            SagaLeaseManager leaseManager,
            SagaExecutionEngine executionEngine,
            @Value("${loom.recovery.batch-size:50}") int batchSize,
            @Value("${loom.recovery.max-concurrent-recoveries:8}") int maxConcurrentRecoveries) {
        this.store = store;
        this.leaseManager = leaseManager;
        this.executionEngine = executionEngine;
        this.batchSize = Math.max(1, batchSize);
        this.recoveryPermits = new Semaphore(Math.max(1, maxConcurrentRecoveries));
        log.info(
                "SagaRecoverySweeper enabled (batchSize={}, maxConcurrentRecoveries={})",
                this.batchSize,
                Math.max(1, maxConcurrentRecoveries));
    }

    @Scheduled(
            fixedDelayString = "${loom.recovery.poll-interval-ms:15000}",
            initialDelayString = "${loom.recovery.initial-delay-ms:5000}"
    )
    public void sweepExpiredWorkflows() {
        if (shuttingDown.get()) {
            return;
        }

        List<String> expiredRoots;
        try {
            expiredRoots = store.findExpiredActiveRoots(batchSize);
        } catch (Exception e) {
            log.warn("Recovery sweep failed to query expired roots", e);
            return;
        }

        if (expiredRoots.isEmpty()) {
            return;
        }

        log.info("Recovery sweep found {} expired workflow root(s)", expiredRoots.size());
        for (String rootPathKey : expiredRoots) {
            if (shuttingDown.get()) {
                break;
            }
            if (!inFlightRecoveries.add(rootPathKey)) {
                log.debug("Skipping [{}] — recovery already in flight on this worker", rootPathKey);
                continue;
            }

            boolean permitAcquired = false;
            boolean handedOffToFuture = false;
            try {
                if (!tryFenceRootLease(rootPathKey)) {
                    log.debug("Skipping [{}] — root lease not stolen by worker={}",
                            rootPathKey, leaseManager.getWorkerId());
                    continue;
                }

                recoveryPermits.acquire();
                permitAcquired = true;
                leaseManager.track(rootPathKey);

                log.info("Triggering automatic recovery for workflow [{}] on worker={}",
                        rootPathKey, leaseManager.getWorkerId());
                CompletableFuture<Void> future = executionEngine.resumeWorkflow(rootPathKey);
                if (future == null) {
                    leaseManager.untrack(rootPathKey);
                    continue;
                }

                handedOffToFuture = true;
                future.whenComplete((ignored, ex) -> {
                    try {
                        leaseManager.untrack(rootPathKey);
                        if (ex != null) {
                            log.error("Automatic recovery failed for workflow [{}]", rootPathKey, ex);
                        } else {
                            log.info("Automatic recovery finished for workflow [{}]", rootPathKey);
                        }
                    } finally {
                        inFlightRecoveries.remove(rootPathKey);
                        recoveryPermits.release();
                    }
                });
            } catch (InterruptedException ie) {
                Thread.currentThread().interrupt();
                leaseManager.untrack(rootPathKey);
                log.warn("Recovery sweep interrupted while acquiring concurrency permit for [{}]", rootPathKey, ie);
                break;
            } catch (Exception e) {
                leaseManager.untrack(rootPathKey);
                log.error("Failed to dispatch recovery for workflow [{}]", rootPathKey, e);
            } finally {
                if (!handedOffToFuture) {
                    inFlightRecoveries.remove(rootPathKey);
                    if (permitAcquired) {
                        recoveryPermits.release();
                    }
                }
            }
        }
    }

    private boolean tryFenceRootLease(String rootPathKey) {
        Optional<SagaNode> rootOpt = store.findByPathKey(rootPathKey);
        if (rootOpt.isEmpty()) {
            return false;
        }
        SagaNodeState state = rootOpt.get().getState();
        if (state != SagaNodeState.RUNNING && state != SagaNodeState.COMPENSATING) {
            return false;
        }
        Instant nextExpiry = leaseManager.computeLeaseExpiry();
        return store.stealExpiredLease(rootPathKey, state, leaseManager.getWorkerId(), nextExpiry);
    }

    @PreDestroy
    public void shutdown() {
        shuttingDown.set(true);
        log.info("SagaRecoverySweeper stopping new recovery dispatches ({} in-flight)",
                inFlightRecoveries.size());
    }
}