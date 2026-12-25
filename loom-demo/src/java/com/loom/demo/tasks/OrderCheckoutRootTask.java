package com.loom.demo.tasks;

import com.loom.common.model.BatchPolicy;
import com.loom.saga.api.SagaNodeBuilder;
import com.loom.saga.api.SagaTask;
import com.loom.saga.api.TaskResult;
import com.loom.saga.model.SagaNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class OrderCheckoutRootTask implements SagaTask {

    private static final Logger log = LoggerFactory.getLogger(OrderCheckoutRootTask.class);

    @Override
    public String getNodeType() {
        return "ORDER_CHECKOUT_ROOT";
    }

    @Override
    public TaskResult execute(SagaNode node) {
        log.info("[L0 ROOT] Starting checkout saga for payload={}", node.getPayload());

        return SagaNodeBuilder.forParent(node)
                .withPolicy(BatchPolicy.parallel())
                .addChild("payment-batch", "PAYMENT_BATCH", "{\"splits\":4}")
                .addChild("fulfillment-batch", "FULFILLMENT_BATCH", "{\"warehouse\":\"DEL-01\"}")
                .buildResult();
    }

    @Override
    public void compensate(SagaNode node) {
        log.warn("[L0 ROOT ROLLBACK] Cancelling checkout order {}", node.getPathKey());
    }
}