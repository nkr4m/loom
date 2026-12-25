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
public class FulfillmentBatchTask implements SagaTask {

    private static final Logger log = LoggerFactory.getLogger(FulfillmentBatchTask.class);

    @Override
    public String getNodeType() {
        return "FULFILLMENT_BATCH";
    }

    @Override
    public TaskResult execute(SagaNode node) {
        log.info("[L1 FULFILLMENT-BATCH] Spawning 3 sequential steps");

        return SagaNodeBuilder.forParent(node)
                .withPolicy(BatchPolicy.sequential())
                .addChild("step-1-reserve", "RESERVE_STOCK", "{\"sku\":\"LAPTOP-1\"}")
                .addChild("step-2-pack", "PACK_ITEM_FAIL", "{\"sku\":\"LAPTOP-1\"}",
                        FailurePolicy.ABORT_PARENT, 1)
                .addChild("step-3-ship", "SHIP_ORDER", "{\"sku\":\"LAPTOP-1\"}")
                .buildResult();
    }

    @Override
    public void compensate(SagaNode node) {
        log.warn("[L1 FULFILLMENT-BATCH ROLLBACK] Reverting fulfillment batch {}", node.getPathKey());
    }
}