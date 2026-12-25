package com.loom.demo.tasks;

import com.loom.demo.DemoCommerceService;
import com.loom.demo.DemoTaskPayload;
import com.loom.saga.api.SagaTask;
import com.loom.saga.api.TaskResult;
import com.loom.saga.model.SagaNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
public class ChargePaymentTask implements SagaTask {

    private static final Logger log = LoggerFactory.getLogger(ChargePaymentTask.class);
    private final DemoCommerceService commerce;

    public ChargePaymentTask(DemoCommerceService commerce) {
        this.commerce = commerce;
    }

    @Override
    public String getNodeType() {
        return "CHARGE_PAYMENT";
    }

    @Override
    public int maxConcurrency() {
        return 2; // Protect downstream payment gateway via Semaphore bulkhead
    }

    @Override
    public TaskResult execute(SagaNode node) {
        DemoTaskPayload.Payment payment =
                DemoTaskPayload.read(node.getPayload(), DemoTaskPayload.Payment.class);
        if (commerce.consumeTransientPaymentFailure(payment.orderId(), payment.paymentId())) {
            throw new RuntimeException("Transient 503 from Payment Gateway");
        }

        commerce.chargePayment(payment.orderId(), payment.paymentId());
        log.info("[L2 CHARGE] Charged payment={} for order={}", payment.paymentId(), payment.orderId());
        return TaskResult.complete();
    }

    @Override
    public void compensate(SagaNode node) {
        DemoTaskPayload.Payment payment =
                DemoTaskPayload.read(node.getPayload(), DemoTaskPayload.Payment.class);
        commerce.refundPayment(payment.orderId(), payment.paymentId());
        log.warn("[L2 REFUND] Refunded payment={} for order={}",
                payment.paymentId(), payment.orderId());
    }
}