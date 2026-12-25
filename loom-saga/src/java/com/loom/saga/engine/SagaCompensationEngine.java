package com.loom.saga.engine;

import com.loom.common.model.SagaNodeState;
import com.loom.saga.api.SagaTask;
import com.loom.saga.model.SagaNode;
import com.loom.saga.repository.SagaNodeStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class SagaCompensationEngine {

    private static final Logger log = LoggerFactory.getLogger(SagaCompensationEngine.class);

    private final SagaNodeStore store;
    private final SagaTaskRegistry taskRegistry;

    public SagaCompensationEngine(SagaNodeStore store, SagaTaskRegistry taskRegistry) {
        this.store = store;
        this.taskRegistry = taskRegistry;
    }

    /**
     * Aborts all PENDING descendants and compensates all COMPLETED descendants
     * under the given ancestor in strict bottom-up, reverse-sequence order.
     */
    public void compensateSubtree(String ancestorPathKey) {
        log.warn("Initiating bottom-up compensation for subtree: {}", ancestorPathKey);

        // 1. Cancel any descendants that haven't started yet
        List<SagaNode> pendingNodes = store.findDescendantsByStateBottomUp(
                ancestorPathKey, SagaNodeState.PENDING);
        for (SagaNode pending : pendingNodes) {
            boolean aborted = store.transitionState(
                    pending.getPathKey(), SagaNodeState.PENDING, SagaNodeState.ABORTED);
            if (aborted) {
                log.info("Aborted pending node: {}", pending.getPathKey());
            }
        }

        // 2. Roll back completed descendants deepest-first (leaves -> batches)
        List<SagaNode> completedNodes = store.findDescendantsByStateBottomUp(
                ancestorPathKey, SagaNodeState.COMPLETED);
        for (SagaNode completed : completedNodes) {
            compensateSingleNode(completed);
        }
    }

    /**
     * Manually aborts an entire workflow starting from its root node.
     */
    public void abortWorkflow(String rootPathKey) {
        compensateSubtree(rootPathKey);

        store.findByPathKey(rootPathKey).ifPresent(root -> {
            if (root.getState() == SagaNodeState.COMPLETED) {
                compensateSingleNode(root);
            } else if (root.getState() == SagaNodeState.PENDING || root.getState() == SagaNodeState.RUNNING) {
                store.transitionStateWithError(
                        rootPathKey, root.getState(), SagaNodeState.ABORTED, "Manually aborted");
            }
        });
    }

    private void compensateSingleNode(SagaNode node) {
        String pathKey = node.getPathKey();
        boolean claimed = store.transitionState(
                pathKey, SagaNodeState.COMPLETED, SagaNodeState.COMPENSATING);
        if (!claimed) {
            return; // Already compensated or claimed by another rollback pass
        }

        try {
            SagaTask task = taskRegistry.getTask(node.getNodeType());
            log.info("Compensating node [{}] (depth={}, seq={})",
                    pathKey, node.getDepth(), node.getSequenceOrder());

            task.compensate(node);

            store.transitionState(pathKey, SagaNodeState.COMPENSATING, SagaNodeState.COMPENSATED);
            log.info("Compensated node: {}", pathKey);
        } catch (Exception e) {
            log.error("CRITICAL: Compensation failed for node {}", pathKey, e);
            store.transitionStateWithError(
                    pathKey,
                    SagaNodeState.COMPENSATING,
                    SagaNodeState.FAILED,
                    "Compensation failed: " + e.getMessage()
            );
        }
    }
}