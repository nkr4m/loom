package com.loom.saga.api.impl;

import com.loom.common.model.FailurePolicy;
import com.loom.saga.api.LoomClient;
import com.loom.saga.engine.SagaCompensationEngine;
import com.loom.saga.engine.SagaExecutionEngine;
import com.loom.saga.model.SagaNode;
import com.loom.saga.model.SagaNodeEvent;
import com.loom.saga.repository.SagaNodeStore;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;

@Service
public class DefaultLoomClient implements LoomClient {

    private static final int DEFAULT_MAX_RETRIES = 3;

    private final SagaExecutionEngine executionEngine;
    private final SagaCompensationEngine compensationEngine;
    private final SagaNodeStore store;

    public DefaultLoomClient(
            SagaExecutionEngine executionEngine,
            SagaCompensationEngine compensationEngine,
            SagaNodeStore store) {
        this.executionEngine = executionEngine;
        this.compensationEngine = compensationEngine;
        this.store = store;
    }

    @Override
    public CompletableFuture<Void> startWorkflow(String workflowName, String initialPayload) {
        return startWorkflow(workflowName, initialPayload, DEFAULT_MAX_RETRIES);
    }

    @Override
    public CompletableFuture<Void> startWorkflow(String workflowName, String initialPayload, int maxRetries) {
        if (workflowName == null || workflowName.isBlank()) {
            throw new IllegalArgumentException("workflowName must not be blank");
        }
        if (workflowName.contains(SagaNode.PATH_DELIMITER)) {
            throw new IllegalArgumentException("workflowName must not contain '" + SagaNode.PATH_DELIMITER + "'");
        }

        String rootPathKey = workflowName + SagaNode.PATH_DELIMITER + UUID.randomUUID();

        SagaNode rootNode = new SagaNode(
                rootPathKey,
                workflowName,
                0,
                0,
                FailurePolicy.ABORT_PARENT,
                maxRetries,
                initialPayload
        );

        store.save(rootNode);
        return executionEngine.processNodeAsync(rootPathKey);
    }

    @Override
    public CompletableFuture<Void> resumeWorkflow(String rootPathKey) {
        return executionEngine.resumeWorkflow(rootPathKey);
    }

    @Override
    public void abortWorkflow(String rootPathKey) {
        compensationEngine.abortWorkflow(rootPathKey);
    }

    @Override
    public List<SagaNode> getWorkflowTree(String rootPathKey) {
        return store.findWorkflowTree(rootPathKey);
    }

    @Override
    public List<SagaNodeEvent> getWorkflowTimeline(String rootPathKey) {
        return store.findWorkflowTimeline(rootPathKey);
    }

    @Override
    public List<SagaNodeEvent> getNodeHistory(String pathKey) {
        return store.findNodeHistory(pathKey);
    }
}