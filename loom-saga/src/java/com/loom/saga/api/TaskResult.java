package com.loom.saga.api;

import com.loom.common.model.BatchPolicy;
import com.loom.saga.model.SagaNode;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

public record TaskResult(List<SagaNode> children, BatchPolicy batchPolicy) {

    public TaskResult {
        children = children == null ? Collections.emptyList() : List.copyOf(children);
        batchPolicy = Objects.requireNonNullElse(batchPolicy, BatchPolicy.parallel());
    }

    public static TaskResult complete() {
        return new TaskResult(Collections.emptyList(), BatchPolicy.parallel());
    }

    public static TaskResult fanOut(List<SagaNode> children, BatchPolicy policy) {
        return new TaskResult(children, policy);
    }

    public static TaskResult parallel(List<SagaNode> children) {
        return new TaskResult(children, BatchPolicy.parallel());
    }

    public static TaskResult bounded(List<SagaNode> children, int maxInFlight) {
        return new TaskResult(children, BatchPolicy.bounded(maxInFlight));
    }

    public static TaskResult sequential(List<SagaNode> children) {
        return new TaskResult(children, BatchPolicy.sequential());
    }

    public boolean hasChildren() {
        return !children.isEmpty();
    }
}