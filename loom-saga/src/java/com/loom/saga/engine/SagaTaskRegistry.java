package com.loom.saga.engine;

import com.loom.common.exception.LoomException;
import com.loom.saga.api.SagaTask;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

@Component
public class SagaTaskRegistry {

    private static final Logger log = LoggerFactory.getLogger(SagaTaskRegistry.class);

    private final Map<String, SagaTask> tasks = new HashMap<>();
    private final Map<String, Semaphore> bulkheads = new ConcurrentHashMap<>();

    public SagaTaskRegistry(List<SagaTask> availableTasks) {
        for (SagaTask task : availableTasks) {
            String nodeType = task.getNodeType();
            if (tasks.containsKey(nodeType)) {
                throw new LoomException("Duplicate SagaTask registered for nodeType: " + nodeType);
            }
            tasks.put(nodeType, task);

            int limit = task.maxConcurrency();
            if (limit < 1) {
                throw new LoomException("maxConcurrency must be >= 1 for nodeType: " + nodeType);
            }
            if (limit < Integer.MAX_VALUE) {
                bulkheads.put(nodeType, new Semaphore(limit, true));
                log.info("Registered SagaTask [{}] with bulkhead limit={}", nodeType, limit);
            } else {
                log.info("Registered SagaTask [{}] (unbounded)", nodeType);
            }
        }
    }

    public SagaTask getTask(String nodeType) {
        SagaTask task = tasks.get(nodeType);
        if (task == null) {
            throw new LoomException("No SagaTask registered for nodeType: " + nodeType);
        }
        return task;
    }

    /**
     * Acquires a bulkhead permit if this task type defines a maxConcurrency limit.
     * Parks the calling Virtual Thread cheaply without blocking carrier OS threads.
     */
    public void acquireBulkhead(String nodeType, Duration maxWait) throws InterruptedException {
        Semaphore semaphore = bulkheads.get(nodeType);
        if (semaphore != null) {
            boolean acquired = semaphore.tryAcquire(maxWait.toMillis(), TimeUnit.MILLISECONDS);
            if (!acquired) {
                throw new IllegalStateException(
                        "Bulkhead acquire timed out after " + maxWait.toMillis() + "ms for nodeType=" + nodeType);
            }
        }
    }

    public void releaseBulkhead(String nodeType) {
        Semaphore semaphore = bulkheads.get(nodeType);
        if (semaphore != null) {
            semaphore.release();
        }
    }
}