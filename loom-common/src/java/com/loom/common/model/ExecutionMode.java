package com.loom.common.model;

public enum ExecutionMode {
    /**
     * Launch all child nodes concurrently on virtual threads
     * (still bounded by each task's Semaphore bulkhead).
     */
    PARALLEL,

    /**
     * Sliding-window concurrency: run at most N child nodes
     * of this batch in flight at the same time.
     */
    PARALLEL_BOUNDED,

    /**
     * Execute child nodes strictly one by one in insertion order.
     * Stops immediately on the first ABORT_PARENT failure.
     */
    SEQUENTIAL
}