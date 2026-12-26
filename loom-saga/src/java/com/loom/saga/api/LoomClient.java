package com.loom.saga.api;

import com.loom.saga.model.SagaNode;
import com.loom.saga.model.SagaNodeEvent;

import java.util.List;
import java.util.concurrent.CompletableFuture;

public interface LoomClient {

    CompletableFuture<Void> startWorkflow(String workflowName, String initialPayload);

    CompletableFuture<Void> startWorkflow(String workflowName, String initialPayload, int maxRetries);

    CompletableFuture<Void> resumeWorkflow(String rootPathKey);

    void abortWorkflow(String rootPathKey);

    /**
     * Fetches the full node hierarchy for a workflow instance, ordered by creation.
     */
    List<SagaNode> getWorkflowTree(String rootPathKey);

    /**
     * Fetches the full chronological event log for a workflow instance.
     */
    List<SagaNodeEvent> getWorkflowTimeline(String rootPathKey);

    /**
     * Fetches the chronological event log for a single node across attempts.
     */
    List<SagaNodeEvent> getNodeHistory(String pathKey);

    CompletableFuture<Void> startWorkflow(String workflowName, String initialPayload, String idempotencyKey);

    CompletableFuture<Void> startWorkflow(String workflowName, String initialPayload, int maxRetries, String idempotencyKey);
}