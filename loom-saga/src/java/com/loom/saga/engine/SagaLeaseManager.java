package com.loom.saga.engine;

import com.loom.common.model.SagaNodeState;
import com.loom.saga.model.SagaNode;
import com.loom.saga.repository.SagaNodeStore;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Component
public class SagaLeaseManager {

    private static final Logger log = LoggerFactory.getLogger(SagaLeaseManager.class);

    private final SagaNodeStore store;
    private final String workerId;
    private final Duration leaseTtl;
    private final Duration heartbeatInterval;
    private final Set<String> trackedPathKeys = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService heartbeatExecutor;

    public SagaLeaseManager(
            SagaNodeStore store,
            @Value("${loom.saga.worker-id:}") String configuredWorkerId,
            @Value("${loom.saga.lease-ttl:30s}") Duration leaseTtl,
            @Value("${loom.saga.heartbeat-interval:10s}") Duration heartbeatInterval) {
        if (leaseTtl == null || leaseTtl.isZero() || leaseTtl.isNegative()) {
            throw new IllegalArgumentException("loom.saga.lease-ttl must be positive");
        }
        if (heartbeatInterval == null || heartbeatInterval.isZero() || heartbeatInterval.isNegative()) {
            throw new IllegalArgumentException("loom.saga.heartbeat-interval must be positive");
        }
        if (heartbeatInterval.compareTo(leaseTtl) >= 0) {
            log.warn(
                    "loom.saga.heartbeat-interval ({}) >= loom.saga.lease-ttl ({}) for worker={}; leases may expire between heartbeats",
                    heartbeatInterval, leaseTtl, configuredWorkerId);
        }

        this.store = store;
        this.workerId = (configuredWorkerId == null || configuredWorkerId.isBlank())
                ? "worker-" + UUID.randomUUID()
                : configuredWorkerId;
        this.leaseTtl = leaseTtl;
        this.heartbeatInterval = heartbeatInterval;
        this.heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "loom-lease-heartbeat");
            t.setDaemon(true);
            return t;
        });
    }

    @PostConstruct
    public void start() {
        long intervalMs = Math.max(1L, heartbeatInterval.toMillis());
        this.heartbeatExecutor.scheduleWithFixedDelay(
                this::renewActiveLeasesSafely,
                intervalMs,
                intervalMs,
                TimeUnit.MILLISECONDS);
    }

    public String getWorkerId() {
        return workerId;
    }

    public Instant computeLeaseExpiry() {
        return Instant.now().plus(leaseTtl);
    }

    public void track(String pathKey) {
        if (pathKey != null && !pathKey.isBlank()) {
            trackedPathKeys.add(pathKey);
        }
    }

    public void untrack(String pathKey) {
        if (pathKey != null) {
            trackedPathKeys.remove(pathKey);
        }
    }

    private void renewActiveLeasesSafely() {
        if (trackedPathKeys.isEmpty()) {
            return;
        }
        List<String> snapshot = List.copyOf(trackedPathKeys);
        Instant nextExpiry = computeLeaseExpiry();
        try {
            int renewed = store.renewLeases(snapshot, workerId, nextExpiry);
            if (renewed < snapshot.size()) {
                // Batch renew only returns a count, not which keys were stolen or finished;
                // prune keys that are no longer owned or no longer in an active state.
                int pruned = pruneInactiveOrUnownedKeys(snapshot);
                log.warn(
                        "Heartbeat fenced for worker={}: renewed {}/{} tracked leases (pruned {} inactive/stolen keys)",
                        workerId, renewed, snapshot.size(), pruned);
            }
        } catch (Exception ex) {
            log.warn("Lease heartbeat failed for worker={} ({} keys)", workerId, snapshot.size(), ex);
        }
    }

    private int pruneInactiveOrUnownedKeys(List<String> snapshot) {
        int pruned = 0;
        for (String pathKey : snapshot) {
            Optional<SagaNode> nodeOpt = store.findByPathKey(pathKey);
            boolean stillOwnedAndActive = false;
            if (nodeOpt.isPresent()) {
                SagaNode node = nodeOpt.get();
                SagaNodeState state = node.getState();
                stillOwnedAndActive = workerId.equals(node.getLockedBy())
                        && (state == SagaNodeState.RUNNING || state == SagaNodeState.COMPENSATING);
            }
            if (!stillOwnedAndActive && trackedPathKeys.remove(pathKey)) {
                pruned++;
            }
        }
        return pruned;
    }

    @PreDestroy
    public void shutdown() {
        heartbeatExecutor.shutdown();
        try {
            if (!heartbeatExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                heartbeatExecutor.shutdownNow();
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            heartbeatExecutor.shutdownNow();
        }
        trackedPathKeys.clear();
    }
}