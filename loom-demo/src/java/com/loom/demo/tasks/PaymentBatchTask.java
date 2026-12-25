package com.loom.demo.tasks;

import com.loom.common.model.BatchPolicy;
import com.loom.common.model.FailurePolicy;
import com.loom.saga.api.SagaNodeBuilder;
import com.loom.saga.api.SagaTask;
import com.loom.saga.api.TaskResult;
import com.loom.saga.model.SagaNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class PaymentBatchTask implements SagaTask {

    private static final Logger log = LoggerFactory.getLogger(PaymentBatchTask.class);

    @Override
    public String getNodeType() {
        return "PAYMENT_BATCH";
    }

    @Override
    public TaskResult execute(SagaNode node) {
        log.info("[L1 PAYMENT-BATCH] Spawning 4 charges (PARALLEL_BOUNDED max=2)");

        return SagaNodeBuilder.forParent(node)
                .withPolicy(BatchPolicy.bounded(2))
                .addChild("pay-1", "CHARGE_PAYMENT", "{\"id\":\"PAY-1\",\"amount\":250}")
                .addChild("pay-2", "CHARGE_PAYMENT", "{\"id\":\"PAY-2\",\"amount\":500,\"flaky\":true}",
                        FailurePolicy.ABORT_PARENT, 3)
                .addChild("pay-3", "CHARGE_PAYMENT", "{\"id\":\"PAY-3\",\"amount\":150}")
                .addChild("pay-4", "CHARGE_PAYMENT", "{\"id\":\"PAY-4\",\"amount\":100}")
                .buildResult();
    }

    @Override
    public void compensate(SagaNode node) {
        log.warn("[L1 PAYMENT-BATCH ROLLBACK] Closing payment batch {}", node.getPathKey());
    }
}