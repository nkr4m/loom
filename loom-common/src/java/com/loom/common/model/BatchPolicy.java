package com.loom.common.model;

import java.util.Objects;

public record BatchPolicy(ExecutionMode mode, int maxConcurrency) {

    public BatchPolicy {
        Objects.requireNonNull(mode, "ExecutionMode must not be null");
        if (mode == ExecutionMode.PARALLEL_BOUNDED && maxConcurrency < 1) {
            throw new IllegalArgumentException("maxConcurrency must be at least 1 for PARALLEL_BOUNDED mode");
        }
    }

    public static BatchPolicy parallel() {
        return new BatchPolicy(ExecutionMode.PARALLEL, Integer.MAX_VALUE);
    }

    public static BatchPolicy bounded(int maxInFlight) {
        return new BatchPolicy(ExecutionMode.PARALLEL_BOUNDED, maxInFlight);
    }

    public static BatchPolicy sequential() {
        return new BatchPolicy(ExecutionMode.SEQUENTIAL, 1);
    }
}