package com.loom.saga.engine;

import com.loom.saga.repository.SagaNodeStore;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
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
    private final SagaExecutionEngine executionEngine;
    private final int batchSize;
    private final Set<String> inFlightRecoveries = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);

    public SagaRecoverySweeper(
            SagaNodeStore store,
            SagaExecutionEngine executionEngine,
            @Value("${loom.recovery.batch-size:50}") int batchSize) {
        this.store = store;
        this.executionEngine = executionEngine;
        this.batchSize = Math.max(1, batchSize);
        log.info("SagaRecoverySweeper enabled (batchSize={})", this.batchSize);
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
            log.warn("Recovery sweep failed to query expired roots: {}", e.getMessage());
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

            CompletableFuture<Void> future = null;
            try {
                log.info("Triggering automatic recovery for workflow [{}]", rootPathKey);
                future = executionEngine.resumeWorkflow(rootPathKey);
                if (future == null) {
                    inFlightRecoveries.remove(rootPathKey);
                    continue;
                }
                future.whenComplete((ignored, ex) -> {
                    inFlightRecoveries.remove(rootPathKey);
                    if (ex != null) {
                        log.error("Automatic recovery failed for workflow [{}]: {}",
                                rootPathKey, ex.getMessage());
                    } else {
                        log.info("Automatic recovery finished for workflow [{}]", rootPathKey);
                    }
                });
            } catch (Exception e) {
                inFlightRecoveries.remove(rootPathKey);
                log.error("Failed to dispatch recovery for workflow [{}]", rootPathKey, e);
            }
        }
    }

    @PreDestroy
    public void shutdown() {
        shuttingDown.set(true);
        log.info("SagaRecoverySweeper stopping new recovery dispatches ({} in-flight)",
                inFlightRecoveries.size());
    }
}