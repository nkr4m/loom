package com.loom.demo.tasks;

import com.loom.saga.api.SagaTask;
import com.loom.saga.api.TaskResult;
import com.loom.saga.model.SagaNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class ChargePaymentTask implements SagaTask {

    private static final Logger log = LoggerFactory.getLogger(ChargePaymentTask.class);
    private final Set<String> simulatedFirstFailure = ConcurrentHashMap.newKeySet();

    @Override
    public String getNodeType() {
        return "CHARGE_PAYMENT";
    }

    @Override
    public int maxConcurrency() {
        return 2; // Protect downstream payment gateway via Semaphore bulkhead
    }

    @Override
    public TaskResult execute(SagaNode node) throws Exception {
        log.info("[L2 CHARGE] Charging payment: {}", node.getPayload());
        Thread.sleep(300);

        if (node.getPayload().contains("\"flaky\":true")
                && simulatedFirstFailure.add(node.getPathKey())) {
            throw new RuntimeException("Transient 503 from Payment Gateway");
        }

        return TaskResult.complete();
    }

    @Override
    public void compensate(SagaNode node) {
        log.warn("[L2 REFUND] Refunding payment: {}", node.getPayload());
    }
}