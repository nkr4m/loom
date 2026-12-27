package com.loom.outbox.relay;

import com.loom.outbox.api.OutboxPublisher;
import com.loom.outbox.model.OutboxEvent;
import com.loom.outbox.model.OutboxSinkType;
import com.loom.outbox.repository.OutboxEventRepository;
import jakarta.annotation.PreDestroy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.transaction.annotation.Transactional;

import java.time.Duration;
import java.time.Instant;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;

@Component
@ConditionalOnProperty(
        prefix = "loom.outbox.relay",
        name = "enabled",
        havingValue = "true",
        matchIfMissing = true
)
public class OutboxRelayWorker {

    private static final Logger log = LoggerFactory.getLogger(OutboxRelayWorker.class);

    private final OutboxEventRepository repository;
    private final Map<OutboxSinkType, OutboxPublisher> publishers;
    private final String workerId;
    private final int batchSize;
    private final Duration leaseTtl;
    private final Duration baseBackoff;
    private final Duration maxBackoff;

    private final Set<Long> activeBatchIds = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean shuttingDown = new AtomicBoolean(false);
    private final ScheduledExecutorService heartbeatExecutor;

    public OutboxRelayWorker(
            OutboxEventRepository repository,
            List<OutboxPublisher> publisherBeans,
            @Value("${loom.outbox.relay.worker-id:}") String configuredWorkerId,
            @Value("${loom.outbox.relay.batch-size:100}") int batchSize,
            @Value("${loom.outbox.relay.lease-ttl:30s}") Duration leaseTtl,
            @Value("${loom.outbox.relay.heartbeat-interval:10s}") Duration heartbeatInterval,
            @Value("${loom.outbox.relay.base-backoff:500ms}") Duration baseBackoff,
            @Value("${loom.outbox.relay.max-backoff:30s}") Duration maxBackoff) {
        this.repository = repository;
        this.publishers = new EnumMap<>(OutboxSinkType.class);
        for (OutboxPublisher publisher : publisherBeans) {
            this.publishers.put(publisher.supportedSink(), publisher);
        }
        this.workerId = (configuredWorkerId == null || configuredWorkerId.isBlank())
                ? "outbox-relay-" + UUID.randomUUID()
                : configuredWorkerId;
        this.batchSize = Math.max(1, batchSize);
        this.leaseTtl = leaseTtl;
        this.baseBackoff = baseBackoff;
        this.maxBackoff = maxBackoff;

        this.heartbeatExecutor = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread t = new Thread(r, "loom-outbox-heartbeat");
            t.setDaemon(true);
            return t;
        });
        this.heartbeatExecutor.scheduleWithFixedDelay(
                this::renewActiveLeasesSafely,
                heartbeatInterval.toMillis(),
                heartbeatInterval.toMillis(),
                TimeUnit.MILLISECONDS
        );
    }

    @Scheduled(
            fixedDelayString = "${loom.outbox.relay.poll-interval-ms:1000}",
            initialDelayString = "${loom.outbox.relay.initial-delay-ms:2000}"
    )
    public void pollAndRelay() {
        if (shuttingDown.get()) {
            return;
        }

        List<OutboxEvent> batch = claimBatchTx();
        if (batch.isEmpty()) {
            return;
        }

        List<Long> ids = batch.stream().map(OutboxEvent::getId).toList();
        activeBatchIds.addAll(ids);
        try {
            for (OutboxEvent event : batch) {
                if (shuttingDown.get()) {
                    break;
                }
                relaySingleEvent(event);
            }
        } finally {
            activeBatchIds.removeAll(ids);
        }
    }

    @Transactional
    protected List<OutboxEvent> claimBatchTx() {
        Instant now = Instant.now();
        return repository.claimBatch(workerId, batchSize, now, now.plus(leaseTtl));
    }

    private void relaySingleEvent(OutboxEvent event) {
        OutboxPublisher publisher = publishers.get(event.getSinkType());
        if (publisher == null) {
            markFailureTx(event, "No OutboxPublisher registered for sink " + event.getSinkType(), true);
            return;
        }

        try {
            publisher.publish(event);
            markSentTx(event.getId());
        } catch (Exception ex) {
            String message = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
            log.warn("Outbox publish failed for eventId={} id={} attempt={}/{}: {}",
                    event.getEventId(), event.getId(), event.getAttempts() + 1, event.getMaxAttempts(), message);
            markFailureTx(event, message, false);
        }
    }

    @Transactional
    protected void markSentTx(Long id) {
        int updated = repository.markSentFenced(id, workerId, Instant.now());
        if (updated == 0) {
            log.warn("Fencing rejected SENT transition for outbox id={} by worker={}", id, workerId);
        }
    }

    @Transactional
    protected void markFailureTx(OutboxEvent event, String errorMessage, boolean deadLetterImmediately) {
        Instant now = Instant.now();
        Instant nextAttemptAt = deadLetterImmediately ? now : computeNextAttemptAt(event.getAttempts(), now);
        int updated = repository.markFailedFenced(
                event.getId(),
                workerId,
                truncateError(errorMessage),
                nextAttemptAt,
                now
        );
        if (updated == 0) {
            log.warn("Fencing rejected FAILED transition for outbox id={} by worker={}", event.getId(), workerId);
        }
    }

    private Instant computeNextAttemptAt(int currentAttempts, Instant now) {
        long expMs = Math.min(
                maxBackoff.toMillis(),
                baseBackoff.toMillis() * (1L << Math.min(currentAttempts, 30)));
        long jitteredMs = ThreadLocalRandom.current().nextLong(0, expMs + 1);
        return now.plusMillis(jitteredMs);
    }

    private void renewActiveLeasesSafely() {
        if (activeBatchIds.isEmpty()) {
            return;
        }
        List<Long> snapshot = List.copyOf(activeBatchIds);
        Instant now = Instant.now();
        try {
            int renewed = repository.renewLeases(snapshot, workerId, now.plus(leaseTtl), now);
            if (renewed < snapshot.size()) {
                log.warn("Outbox heartbeat fenced for worker={}: renewed {}/{} active leases",
                        workerId, renewed, snapshot.size());
            }
        } catch (Exception ex) {
            log.warn("Outbox lease heartbeat failed for worker={}", workerId, ex);
        }
    }

    private String truncateError(String message) {
        if (message == null) {
            return null;
        }
        return message.length() <= 2000 ? message : message.substring(0, 2000);
    }

    @PreDestroy
    public void shutdown() {
        shuttingDown.set(true);
        heartbeatExecutor.shutdown();
        try {
            if (!heartbeatExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                heartbeatExecutor.shutdownNow();
            }
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
            heartbeatExecutor.shutdownNow();
        }
        activeBatchIds.clear();
    }
}