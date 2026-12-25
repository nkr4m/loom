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
class ReserveStockTask implements SagaTask {

    private static final Logger log = LoggerFactory.getLogger(ReserveStockTask.class);
    private final DemoCommerceService commerce;

    ReserveStockTask(DemoCommerceService commerce) {
        this.commerce = commerce;
    }

    @Override
    public String getNodeType() {
        return "RESERVE_STOCK";
    }

    @Override
    public TaskResult execute(SagaNode node) {
        DemoTaskPayload.Item item = DemoTaskPayload.read(node.getPayload(), DemoTaskPayload.Item.class);
        commerce.reserveStock(node.getPathKey(), new DemoCommerceService.OrderItem(
                item.orderId(), item.sku(), item.warehouse(), item.quantity()));
        log.info("[L2 RESERVE] Reserved {} unit(s) of {} at {}",
                item.quantity(), item.sku(), item.warehouse());
        return TaskResult.complete();
    }

    @Override
    public void compensate(SagaNode node) {
        commerce.releaseStock(node.getPathKey());
        log.warn("[L2 RESERVE ROLLBACK] Released reservation {}", node.getPathKey());
    }
}

@Component
class PackItemTask implements SagaTask {

    private static final Logger log = LoggerFactory.getLogger(PackItemTask.class);
    private final DemoCommerceService commerce;

    PackItemTask(DemoCommerceService commerce) {
        this.commerce = commerce;
    }

    @Override
    public String getNodeType() {
        return "PACK_ITEM";
    }

    @Override
    public TaskResult execute(SagaNode node) {
        DemoTaskPayload.Item item = DemoTaskPayload.read(node.getPayload(), DemoTaskPayload.Item.class);
        commerce.packItem(new DemoCommerceService.OrderItem(
                item.orderId(), item.sku(), item.warehouse(), item.quantity()));
        log.info("[L2 PACK] Packed {} for order={}", item.sku(), item.orderId());
        return TaskResult.complete();
    }

    @Override
    public void compensate(SagaNode node) {
        DemoTaskPayload.Item item = DemoTaskPayload.read(node.getPayload(), DemoTaskPayload.Item.class);
        commerce.unpackItem(new DemoCommerceService.OrderItem(
                item.orderId(), item.sku(), item.warehouse(), item.quantity()));
        log.info("[L2 PACK ROLLBACK] Unpacked {} for order={}", item.sku(), item.orderId());
    }
}

@Component
class ShipOrderTask implements SagaTask {

    private static final Logger log = LoggerFactory.getLogger(ShipOrderTask.class);
    private final DemoCommerceService commerce;

    ShipOrderTask(DemoCommerceService commerce) {
        this.commerce = commerce;
    }

    @Override
    public String getNodeType() {
        return "SHIP_ORDER";
    }

    @Override
    public TaskResult execute(SagaNode node) {
        DemoTaskPayload.Item item = DemoTaskPayload.read(node.getPayload(), DemoTaskPayload.Item.class);
        commerce.shipItem(new DemoCommerceService.OrderItem(
                item.orderId(), item.sku(), item.warehouse(), item.quantity()));
        log.info("[L2 SHIP] Marked {} shipped for order={}", item.sku(), item.orderId());
        return TaskResult.complete();
    }

    @Override
    public void compensate(SagaNode node) {
        DemoTaskPayload.Item item = DemoTaskPayload.read(node.getPayload(), DemoTaskPayload.Item.class);
        commerce.voidShipment(new DemoCommerceService.OrderItem(
                item.orderId(), item.sku(), item.warehouse(), item.quantity()));
        log.warn("[L2 SHIP ROLLBACK] Voided shipment for {} in order={}", item.sku(), item.orderId());
    }
}