package com.loom.demo.tasks;

import com.loom.demo.DemoCommerceService;
import com.loom.demo.DemoTaskPayload;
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
    private final DemoCommerceService commerce;

    public OrderCheckoutRootTask(DemoCommerceService commerce) {
        this.commerce = commerce;
    }

    @Override
    public String getNodeType() {
        return "ORDER_CHECKOUT_ROOT";
    }

    @Override
    public TaskResult execute(SagaNode node) {
        DemoTaskPayload.Order order = DemoTaskPayload.read(node.getPayload(), DemoTaskPayload.Order.class);
        commerce.beginCheckout(order.orderId());
        log.info("[L0 ROOT] Starting checkout for order={}", order.orderId());

        return SagaNodeBuilder.forParent(node)
                .withPolicy(BatchPolicy.parallel())
                .addChild("payment-batch", "PAYMENT_BATCH", DemoTaskPayload.write(order))
                .addChild("fulfillment-batch", "FULFILLMENT_BATCH", DemoTaskPayload.write(order))
                .buildResult();
    }

    @Override
    public void compensate(SagaNode node) {
        DemoTaskPayload.Order order = DemoTaskPayload.read(node.getPayload(), DemoTaskPayload.Order.class);
        commerce.cancelOrderAfterCompensation(order.orderId());
        log.warn("[L0 ROOT ROLLBACK] Cancelled checkout order {}", order.orderId());
    }
}