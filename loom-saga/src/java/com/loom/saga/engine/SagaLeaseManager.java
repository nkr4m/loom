package com.loom.saga.engine;

import com.loom.saga.repository.SagaNodeStore;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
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
    private final Set<String> trackedPathKeys = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService heartbeatExecutor;

    public SagaLeaseManager(
            SagaNodeStore store,
            @Value("${loom.saga.worker-id:}") String configuredWorkerId,
            @Value("${loom.saga.lease-ttl:30s}") Duration leaseTtl,
            @Value("${loom.saga.heartbeat-interval:10s}") Duration heartbeatInterval) {
        this.store = store;
        this.workerId = (configuredWorkerId == null || configuredWorkerId.isBlank())
                ? "worker-" + UUID.randomUUID()
                : configuredWorkerId;
        this.leaseTtl = leaseTtl;
        this.heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "loom-lease-heartbeat");
            t.setDaemon(true);
            return t;
        });
        this.heartbeatExecutor.scheduleWithFixedDelay(
                this::renewActiveLeasesSafely,
                heartbeatInterval.toMillis(),
                heartbeatInterval.toMillis(),
                TimeUnit.MILLISECONDS);
    }

    public String getWorkerId() {
        return workerId;
    }

    public Instant computeLeaseExpiry() {
        return Instant.now().plus(leaseTtl);
    }

    public void track(String pathKey) {
        trackedPathKeys.add(pathKey);
    }

    public void untrack(String pathKey) {
        trackedPathKeys.remove(pathKey);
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
                log.warn(
                        "Heartbeat fenced for worker={}: renewed {}/{} tracked leases (some may have completed or been stolen)",
                        workerId, renewed, snapshot.size());
            }
        } catch (Exception ex) {
            log.warn("Lease heartbeat failed for worker={} ({} keys)", workerId, snapshot.size(), ex);
        }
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