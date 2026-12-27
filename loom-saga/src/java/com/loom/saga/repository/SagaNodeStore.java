package com.loom.saga.repository;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.loom.common.model.BatchPolicy;
import com.loom.common.model.SagaEventType;
import com.loom.common.model.SagaNodeState;
import com.loom.saga.model.SagaNode;
import com.loom.saga.model.SagaNodeEvent;

import org.springframework.data.domain.PageRequest;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Service
public class SagaNodeStore {

    private final SagaNodeRepository nodeRepository;
    private final SagaNodeEventRepository eventRepository;
    private final ObjectMapper objectMapper;

    public SagaNodeStore(
            SagaNodeRepository nodeRepository,
            SagaNodeEventRepository eventRepository,
            ObjectMapper objectMapper) {
        this.nodeRepository = nodeRepository;
        this.eventRepository = eventRepository;
        this.objectMapper = objectMapper;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public SagaNode save(SagaNode node) {
        SagaNode saved = nodeRepository.saveAndFlush(node);
        eventRepository.save(createdEventFor(saved, Instant.now()));
        return saved;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public List<SagaNode> saveAll(List<SagaNode> nodes) {
        List<SagaNode> saved = nodeRepository.saveAllAndFlush(nodes);
        Instant now = Instant.now();
        List<SagaNodeEvent> events = saved.stream()
                .map(n -> createdEventFor(n, now))
                .toList();
        eventRepository.saveAll(events);
        return saved;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public List<SagaNode> saveChildrenWithPolicy(
            String parentPathKey,
            String workerId,
            List<SagaNode> children,
            BatchPolicy policy) {
        Instant now = Instant.now();
        int updated = nodeRepository.updateBatchPolicyFenced(
                parentPathKey,
                workerId,
                policy.mode().name(),
                policy.maxConcurrency(),
                now);
        if (updated == 0) {
            return List.of();
        }

        List<SagaNode> saved = nodeRepository.saveAllAndFlush(children);
        List<SagaNodeEvent> events = saved.stream()
                .map(n -> createdEventFor(n, now))
                .toList();
        eventRepository.saveAll(events);
        return saved;
    }

    @Transactional(readOnly = true)
    public Optional<SagaNode> findByPathKey(String pathKey) {
        return nodeRepository.findByPathKey(pathKey);
    }

    @Transactional(readOnly = true)
    public List<SagaNode> findDirectChildren(SagaNode parent) {
        return nodeRepository.findDirectChildren(parent.getPathKey(), parent.getDepth() + 1);
    }

    @Transactional(readOnly = true)
    public List<SagaNode> findDescendantsByStateBottomUp(String ancestorPathKey, SagaNodeState state) {
        return nodeRepository.findDescendantsByStateBottomUp(ancestorPathKey, state);
    }

    @Transactional(readOnly = true)
    public List<SagaNode> findWorkflowTree(String rootPathKey) {
        return nodeRepository.findWorkflowTree(rootPathKey);
    }

    @Transactional(readOnly = true)
    public List<SagaNodeEvent> findWorkflowTimeline(String rootPathKey) {
        return eventRepository.findByRootPathKeyOrderByIdAsc(rootPathKey);
    }

    @Transactional(readOnly = true)
    public List<SagaNodeEvent> findNodeHistory(String pathKey) {
        return eventRepository.findByPathKeyOrderByIdAsc(pathKey);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean claimWithLease(
            String pathKey,
            SagaNodeState expected,
            SagaNodeState target,
            String workerId,
            Instant leaseExpiresAt) {
        Instant now = Instant.now();
        boolean claimed = nodeRepository.claimStateWithLease(
                pathKey, expected, target, workerId, leaseExpiresAt, now) == 1;
        if (claimed) {
            SagaEventType eventType = mapStateToEventType(expected, target);
            if (eventType != null) {
                eventRepository.save(new SagaNodeEvent(
                        SagaNode.extractRootPathKey(pathKey),
                        pathKey,
                        eventType,
                        null,
                        null,
                        toJson(Map.of("workerId", workerId)),
                        now));
            }
        }
        return claimed;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean stealExpiredLease(
            String pathKey,
            SagaNodeState expectedState,
            String workerId,
            Instant leaseExpiresAt) {
        Instant now = Instant.now();
        boolean stolen = nodeRepository.stealExpiredLease(
                pathKey, expectedState, workerId, leaseExpiresAt, now) == 1;
        if (stolen) {
            SagaEventType eventType = (expectedState == SagaNodeState.COMPENSATING)
                    ? SagaEventType.COMPENSATION_STARTED
                    : SagaEventType.NODE_STARTED;
            Map<String, Object> meta = new LinkedHashMap<>();
            meta.put("workerId", workerId);
            meta.put("recovered", true);
            eventRepository.save(new SagaNodeEvent(
                    SagaNode.extractRootPathKey(pathKey),
                    pathKey,
                    eventType,
                    null,
                    "Lease stolen after expiry by worker " + workerId,
                    toJson(meta),
                    now));
        }
        return stolen;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public int renewLeases(Collection<String> pathKeys, String workerId, Instant leaseExpiresAt) {
        if (pathKeys == null || pathKeys.isEmpty()) {
            return 0;
        }
        return nodeRepository.renewLeases(pathKeys, workerId, leaseExpiresAt, Instant.now());
    }

    public boolean transitionState(
            String pathKey,
            String workerId,
            SagaNodeState expected,
            SagaNodeState target) {
        return transitionStateWithEvent(pathKey, workerId, expected, target, null, null, null);
    }

    public boolean transitionStateWithError(
            String pathKey,
            String workerId,
            SagaNodeState expected,
            SagaNodeState target,
            String errorMessage) {
        return transitionStateWithEvent(pathKey, workerId, expected, target, null, errorMessage, null);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean transitionStateWithEvent(
            String pathKey,
            String workerId,
            SagaNodeState expected,
            SagaNodeState target,
            Integer attempt,
            String message,
            String metadataJson) {
        Instant now = Instant.now();
        boolean updated = nodeRepository.transitionStateAtomicallyFenced(
                pathKey, workerId, expected, target, now) == 1;
        if (updated) {
            SagaEventType eventType = mapStateToEventType(expected, target);
            if (eventType != null) {
                eventRepository.save(new SagaNodeEvent(
                        SagaNode.extractRootPathKey(pathKey),
                        pathKey,
                        eventType,
                        attempt,
                        message,
                        metadataJson,
                        now));
            }
        }
        return updated;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean recordRetryAttempt(
            String pathKey,
            String workerId,
            int attempt,
            long backoffMs,
            String errorMessage) {
        Instant now = Instant.now();
        if (nodeRepository.incrementRetryCountFenced(pathKey, workerId, now) == 1) {
            eventRepository.save(new SagaNodeEvent(
                    SagaNode.extractRootPathKey(pathKey),
                    pathKey,
                    SagaEventType.NODE_RETRIED,
                    attempt,
                    errorMessage,
                    toJson(Map.of("backoffMs", backoffMs)),
                    now));
            return true;
        }
        return false;
    }

    private SagaNodeEvent createdEventFor(SagaNode node, Instant now) {
        Map<String, Object> meta = new LinkedHashMap<>();
        meta.put("depth", node.getDepth());
        meta.put("failurePolicy", node.getFailurePolicy().name());
        meta.put("maxRetries", node.getMaxRetries());
        return new SagaNodeEvent(
                node.resolveRootPathKey(),
                node.getPathKey(),
                SagaEventType.NODE_CREATED,
                null,
                "Node created with type=" + node.getNodeType(),
                toJson(meta),
                now);
    }

    private String toJson(Object value) {
        try {
            return objectMapper.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize saga event metadata", e);
        }
    }

    private SagaEventType mapStateToEventType(SagaNodeState expected, SagaNodeState target) {
        if (expected == SagaNodeState.COMPENSATING && target == SagaNodeState.FAILED) {
            return SagaEventType.COMPENSATION_FAILED;
        }
        return switch (target) {
            case RUNNING -> SagaEventType.NODE_STARTED;
            case COMPLETED -> SagaEventType.NODE_COMPLETED;
            case FAILED -> SagaEventType.NODE_FAILED;
            case ABORTED -> SagaEventType.NODE_ABORTED;
            case COMPENSATING -> SagaEventType.COMPENSATION_STARTED;
            case COMPENSATED -> SagaEventType.COMPENSATION_COMPLETED;
            case COMPENSATION_FAILED -> SagaEventType.COMPENSATION_FAILED;
            case PENDING -> null;
        };
    }

    @Transactional(readOnly = true)
    public List<String> findExpiredActiveRoots(int batchSize) {
        return nodeRepository.findExpiredActiveRoots(
                Instant.now(), PageRequest.of(0, Math.max(1, batchSize)));
    }

    @Transactional(readOnly = true)
    public Optional<SagaNode> findByIdempotencyKey(String idempotencyKey) {
        return nodeRepository.findByIdempotencyKey(idempotencyKey);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean completeNode(
            String pathKey,
            String workerId,
            Integer attempt,
            String outputJson,
            String metadataJson) {
        Instant now = Instant.now();
        boolean updated = nodeRepository.completeNodeWithOutputFenced(
                pathKey, workerId, outputJson, now) == 1;
        if (updated) {
            eventRepository.save(new SagaNodeEvent(
                    SagaNode.extractRootPathKey(pathKey),
                    pathKey,
                    SagaEventType.NODE_COMPLETED,
                    attempt,
                    null,
                    metadataJson,
                    now));
        }
        return updated;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean abortPendingNode(String pathKey, String reason) {
        Instant now = Instant.now();
        boolean updated = nodeRepository.abortPendingNode(pathKey, now) == 1;
        if (updated) {
            eventRepository.save(new SagaNodeEvent(
                    SagaNode.extractRootPathKey(pathKey),
                    pathKey,
                    SagaEventType.NODE_ABORTED,
                    null,
                    reason,
                    null,
                    now));
        }
        return updated;
    }
    
    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordEvent(
            String pathKey,
            SagaEventType eventType,
            Integer attempt,
            String message,
            String metadataJson) {
        eventRepository.save(new SagaNodeEvent(
                SagaNode.extractRootPathKey(pathKey),
                pathKey,
                eventType,
                attempt,
                message,
                metadataJson,
                Instant.now()));
    }
}