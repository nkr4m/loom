package com.loom.demo.tasks;

import com.loom.demo.DemoCommerceService;
import com.loom.demo.DemoTaskPayload;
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
    private final DemoCommerceService commerce;

    public FulfillmentBatchTask(DemoCommerceService commerce) {
        this.commerce = commerce;
    }

    @Override
    public String getNodeType() {
        return "FULFILLMENT_BATCH";
    }

    @Override
    public TaskResult execute(SagaNode node) {
        DemoTaskPayload.Order order = DemoTaskPayload.read(node.getPayload(), DemoTaskPayload.Order.class);
        var items = commerce.findOrderItems(order.orderId());
        log.info("[L1 FULFILLMENT-BATCH] Spawning fulfillment steps for {} item(s) in order={}",
                items.size(), order.orderId());

        SagaNodeBuilder builder = SagaNodeBuilder.forParent(node)
                .withPolicy(BatchPolicy.sequential());
        for (DemoCommerceService.OrderItem item : items) {
            String suffix = item.sku();
            String payload = DemoTaskPayload.write(new DemoTaskPayload.Item(
                    item.orderId(), item.sku(), item.warehouse(), item.quantity()));
            builder.addChild("reserve-" + suffix, "RESERVE_STOCK", payload);
            builder.addChild("pack-" + suffix, "PACK_ITEM", payload,
                    FailurePolicy.ABORT_PARENT, 0);
            builder.addChild("ship-" + suffix, "SHIP_ORDER", payload);
        }
        return builder.buildResult();
    }
}