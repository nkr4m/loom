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
public class PaymentBatchTask implements SagaTask {

    private static final Logger log = LoggerFactory.getLogger(PaymentBatchTask.class);
    private final DemoCommerceService commerce;

    public PaymentBatchTask(DemoCommerceService commerce) {
        this.commerce = commerce;
    }

    @Override
    public String getNodeType() {
        return "PAYMENT_BATCH";
    }

    @Override
    public TaskResult execute(SagaNode node) {
        DemoTaskPayload.Order order = DemoTaskPayload.read(node.getPayload(), DemoTaskPayload.Order.class);
        var payments = commerce.findPayments(order.orderId());
        log.info("[L1 PAYMENT-BATCH] Spawning {} charges for order={} (PARALLEL_BOUNDED max=2)",
                payments.size(), order.orderId());

        SagaNodeBuilder builder = SagaNodeBuilder.forParent(node)
                .withPolicy(BatchPolicy.bounded(2));
        for (DemoCommerceService.PaymentPlan payment : payments) {
            DemoTaskPayload.Payment payload = new DemoTaskPayload.Payment(order.orderId(), payment.paymentId());
            builder.addChild(
                    payment.paymentId(),
                    "CHARGE_PAYMENT",
                    DemoTaskPayload.write(payload),
                    FailurePolicy.ABORT_PARENT,
                    3);
        }
        return builder.buildResult();
    }

}