package com.loom.saga.api;

import com.loom.common.model.BatchPolicy;
import com.loom.common.model.FailurePolicy;
import com.loom.saga.model.SagaNode;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

public class SagaNodeBuilder {

    private static final int DEFAULT_MAX_RETRIES = 3;

    private final String parentPathKey;
    private final int childDepth;
    private final List<SagaNode> children = new ArrayList<>();
    private BatchPolicy batchPolicy = BatchPolicy.parallel();

    private SagaNodeBuilder(String parentPathKey, int childDepth) {
        this.parentPathKey = Objects.requireNonNull(parentPathKey, "parentPathKey must not be null");
        this.childDepth = childDepth;
    }

    public static SagaNodeBuilder forParent(SagaNode parent) {
        Objects.requireNonNull(parent, "parent node must not be null");
        return new SagaNodeBuilder(parent.getPathKey(), parent.getDepth() + 1);
    }

    public SagaNodeBuilder withPolicy(BatchPolicy batchPolicy) {
        this.batchPolicy = Objects.requireNonNull(batchPolicy, "batchPolicy must not be null");
        return this;
    }

    public SagaNodeBuilder addChild(String childId, String nodeType, String payload) {
        return addChild(childId, nodeType, payload, FailurePolicy.ABORT_PARENT, DEFAULT_MAX_RETRIES);
    }

    public SagaNodeBuilder addChild(
            String childId,
            String nodeType,
            String payload,
            FailurePolicy failurePolicy) {
        return addChild(childId, nodeType, payload, failurePolicy, DEFAULT_MAX_RETRIES);
    }

    public SagaNodeBuilder addChild(
            String childId,
            String nodeType,
            String payload,
            FailurePolicy failurePolicy,
            int maxRetries) {
        Objects.requireNonNull(childId, "childId must not be null");
        Objects.requireNonNull(nodeType, "nodeType must not be null");
        if (childId.isBlank() || childId.contains(SagaNode.PATH_DELIMITER)) {
            throw new IllegalArgumentException(
                    "childId must not be blank or contain '" + SagaNode.PATH_DELIMITER + "'");
        }

        String childPathKey = parentPathKey + SagaNode.PATH_DELIMITER + childId;
        int sequenceOrder = children.size();

        SagaNode child = new SagaNode(
                childPathKey,
                nodeType,
                childDepth,
                sequenceOrder,
                failurePolicy,
                maxRetries,
                payload
        );

        children.add(child);
        return this;
    }

    public List<SagaNode> buildNodes() {
        return List.copyOf(children);
    }

    public TaskResult buildResult() {
        return TaskResult.fanOut(children, batchPolicy);
    }
    
    public TaskResult buildResult(String outputJson) {
        return TaskResult.fanOut(children, batchPolicy, outputJson);
    }
}