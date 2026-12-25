package com.loom.demo.tasks;

import com.loom.saga.api.SagaTask;
import com.loom.saga.api.TaskResult;
import com.loom.saga.model.SagaNode;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

@Component
class ReserveStockTask implements SagaTask {

    private static final Logger log = LoggerFactory.getLogger(ReserveStockTask.class);

    @Override
    public String getNodeType() { return "RESERVE_STOCK"; }

    @Override
    public TaskResult execute(SagaNode node) throws Exception {
        log.info("[L2 RESERVE] Reserving warehouse stock: {}", node.getPayload());
        Thread.sleep(400);
        return TaskResult.complete();
    }

    @Override
    public void compensate(SagaNode node) {
        log.warn("[L2 RESERVE ROLLBACK] Releasing stock hold: {}", node.getPayload());
    }
}

@Component
class PackItemFailTask implements SagaTask {

    private static final Logger log = LoggerFactory.getLogger(PackItemFailTask.class);

    @Override
    public String getNodeType() { return "PACK_ITEM_FAIL"; }

    @Override
    public TaskResult execute(SagaNode node) throws Exception {
        log.info("[L2 PACK] Attempting to pack item (will fail permanently)...");
        Thread.sleep(600);
        throw new RuntimeException("Warehouse scanner offline (permanent failure)");
    }

    @Override
    public void compensate(SagaNode node) {
        log.info("[L2 PACK ROLLBACK] Never called because forward execution failed.");
    }
}

@Component
class ShipOrderTask implements SagaTask {

    private static final Logger log = LoggerFactory.getLogger(ShipOrderTask.class);

    @Override
    public String getNodeType() { return "SHIP_ORDER"; }

    @Override
    public TaskResult execute(SagaNode node) {
        log.info("[L2 SHIP] Shipping order: {}", node.getPayload());
        return TaskResult.complete();
    }
}