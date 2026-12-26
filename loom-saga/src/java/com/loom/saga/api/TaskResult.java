package com.loom.saga.api;

import com.loom.common.model.BatchPolicy;
import com.loom.saga.model.SagaNode;

import java.util.Collections;
import java.util.List;
import java.util.Objects;

public record TaskResult(List<SagaNode> children, BatchPolicy batchPolicy, String outputJson) {

    public TaskResult {
        children = children == null ? Collections.emptyList() : List.copyOf(children);
        batchPolicy = Objects.requireNonNullElse(batchPolicy, BatchPolicy.parallel());
    }

    public TaskResult(List<SagaNode> children, BatchPolicy batchPolicy) {
        this(children, batchPolicy, null);
    }

    public static TaskResult complete() {
        return new TaskResult(Collections.emptyList(), BatchPolicy.parallel(), null);
    }

    public static TaskResult complete(String outputJson) {
        return new TaskResult(Collections.emptyList(), BatchPolicy.parallel(), outputJson);
    }

    public static TaskResult fanOut(List<SagaNode> children, BatchPolicy policy) {
        return new TaskResult(children, policy, null);
    }

    public static TaskResult fanOut(List<SagaNode> children, BatchPolicy policy, String outputJson) {
        return new TaskResult(children, policy, outputJson);
    }

    public static TaskResult parallel(List<SagaNode> children) {
        return new TaskResult(children, BatchPolicy.parallel(), null);
    }

    public static TaskResult bounded(List<SagaNode> children, int maxInFlight) {
        return new TaskResult(children, BatchPolicy.bounded(maxInFlight), null);
    }

    public static TaskResult sequential(List<SagaNode> children) {
        return new TaskResult(children, BatchPolicy.sequential(), null);
    }

    public TaskResult withOutput(String outputJson) {
        return new TaskResult(this.children, this.batchPolicy, outputJson);
    }

    public boolean hasChildren() {
        return !children.isEmpty();
    }
}