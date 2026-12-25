package com.loom.saga.engine;

import com.loom.saga.repository.SagaNodeStore;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.net.InetAddress;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

@Service
public class SagaLeaseManager {

    private static final Logger log = LoggerFactory.getLogger(SagaLeaseManager.class);

    private final SagaNodeStore store;
    private final String workerId;
    private final Duration leaseDuration;
    private final Set<String> activeLeases = ConcurrentHashMap.newKeySet();
    private final ScheduledExecutorService heartbeatScheduler;

    public SagaLeaseManager(
            SagaNodeStore store,
            @Value("${loom.lease.duration-seconds:30}") long leaseDurationSeconds,
            @Value("${loom.lease.heartbeat-interval-seconds:10}") long heartbeatIntervalSeconds) {
        this.store = store;
        this.workerId = resolveWorkerId();
        this.leaseDuration = Duration.ofSeconds(Math.max(5, leaseDurationSeconds));
        long intervalSeconds = Math.max(1, Math.min(heartbeatIntervalSeconds, this.leaseDuration.toSeconds() / 2));

        this.heartbeatScheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "loom-lease-heartbeat");
            t.setDaemon(true);
            return t;
        });

        this.heartbeatScheduler.scheduleAtFixedRate(
                this::renewActiveLeases,
                intervalSeconds,
                intervalSeconds,
                TimeUnit.SECONDS
        );

        log.info("SagaLeaseManager started (workerId={}, leaseDuration={}s, heartbeatInterval={}s)",
                workerId, this.leaseDuration.toSeconds(), intervalSeconds);
    }

    public String getWorkerId() {
        return workerId;
    }

    public Instant computeLeaseExpiry() {
        return Instant.now().plus(leaseDuration);
    }

    public void track(String pathKey) {
        activeLeases.add(pathKey);
    }

    public void untrack(String pathKey) {
        activeLeases.remove(pathKey);
    }

    private void renewActiveLeases() {
        if (activeLeases.isEmpty()) {
            return;
        }
        List<String> snapshot = List.copyOf(activeLeases);
        try {
            int renewed = store.renewLeases(snapshot, workerId, computeLeaseExpiry());
            log.debug("Renewed {}/{} active leases for worker {}", renewed, snapshot.size(), workerId);
        } catch (Exception e) {
            log.warn("Failed to renew {} active leases for worker {}: {}",
                    snapshot.size(), workerId, e.getMessage());
        }
    }

    private String resolveWorkerId() {
        String host = "loom-node";
        try {
            host = InetAddress.getLocalHost().getHostName();
        } catch (Exception ignored) {
            // Fall back to default prefix
        }
        return host + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @PreDestroy
    public void shutdown() {
        heartbeatScheduler.shutdownNow();
        activeLeases.clear();
    }
}