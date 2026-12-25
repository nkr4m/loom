package com.loom.demo;

import com.loom.common.exception.LoomException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.List;

@Service
public class DemoCommerceService {

    private static final Logger log = LoggerFactory.getLogger(DemoCommerceService.class);

    private final JdbcTemplate jdbc;

    public DemoCommerceService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public void beginCheckout(String orderId) {
        int updated = jdbc.update(
                "UPDATE demo_order SET status = 'PROCESSING' "
                        + "WHERE order_id = ? AND status IN ('PENDING', 'PROCESSING')",
                orderId);
        if (updated == 0) {
            throw new LoomException("Order cannot enter checkout: " + orderId);
        }
    }

    public List<PaymentPlan> findPayments(String orderId) {
        List<PaymentPlan> payments = jdbc.query(
                "SELECT payment_id, amount_cents FROM demo_payment "
                        + "WHERE order_id = ? AND status IN ('PENDING', 'CHARGED') ORDER BY payment_id",
                (rs, rowNum) -> new PaymentPlan(rs.getString("payment_id"), rs.getLong("amount_cents")),
                orderId);
        if (payments.isEmpty()) {
            throw new LoomException("No chargeable payments found for order: " + orderId);
        }
        return payments;
    }

    public List<OrderItem> findOrderItems(String orderId) {
        List<OrderItem> items = jdbc.query(
                "SELECT sku, warehouse, quantity FROM demo_order_item "
                        + "WHERE order_id = ? ORDER BY sku",
                (rs, rowNum) -> new OrderItem(
                        orderId,
                        rs.getString("sku"),
                        rs.getString("warehouse"),
                        rs.getInt("quantity")),
                orderId);
        if (items.isEmpty()) {
            throw new LoomException("No fulfillment items found for order: " + orderId);
        }
        return items;
    }

    public boolean consumeTransientPaymentFailure(String orderId, String paymentId) {
        return jdbc.update(
                "UPDATE demo_payment SET retry_failures_remaining = retry_failures_remaining - 1 "
                        + "WHERE order_id = ? AND payment_id = ? AND retry_failures_remaining > 0",
                orderId,
                paymentId) == 1;
    }

    @Transactional
    public void chargePayment(String orderId, String paymentId) {
        int updated = jdbc.update(
                "UPDATE demo_payment SET status = 'CHARGED', "
                        + "gateway_reference = 'DEMO-CHARGE:' || payment_id "
                        + "WHERE order_id = ? AND payment_id = ? AND status = 'PENDING'",
                orderId,
                paymentId);
        if (updated == 0 && !"CHARGED".equals(paymentStatus(orderId, paymentId))) {
            throw new LoomException("Payment is not chargeable: " + paymentId);
        }
        markOrderShippedIfComplete(orderId);
    }

    @Transactional
    public void refundPayment(String orderId, String paymentId) {
        int updated = jdbc.update(
                "UPDATE demo_payment SET status = 'REFUNDED', "
                        + "refund_reference = 'DEMO-REFUND:' || payment_id "
                        + "WHERE order_id = ? AND payment_id = ? AND status = 'CHARGED'",
                orderId,
                paymentId);
        if (updated == 0 && !"REFUNDED".equals(paymentStatus(orderId, paymentId))) {
            throw new LoomException("Cannot refund payment that was not charged: " + paymentId);
        }
        tryCancelOrderAfterCompensation(orderId);
    }

    @Transactional
    public void reserveStock(String reservationKey, OrderItem item) {
        List<String> existing = jdbc.query(
                "SELECT status FROM demo_stock_reservation WHERE reservation_key = ?",
                (rs, rowNum) -> rs.getString("status"),
                reservationKey);
        if (!existing.isEmpty()) {
            if ("HELD".equals(existing.get(0))) {
                return;
            }
            throw new LoomException("Stock reservation was already released: " + reservationKey);
        }

        int updated = jdbc.update(
                "UPDATE demo_inventory SET available_quantity = available_quantity - ? "
                        + "WHERE warehouse = ? AND sku = ? AND available_quantity >= ?",
                item.quantity(),
                item.warehouse(),
                item.sku(),
                item.quantity());
        if (updated != 1) {
            throw new LoomException("Insufficient inventory for " + item.sku()
                    + " at " + item.warehouse());
        }

        jdbc.update(
                "INSERT INTO demo_stock_reservation "
                        + "(reservation_key, order_id, warehouse, sku, quantity, status) "
                        + "VALUES (?, ?, ?, ?, ?, 'HELD')",
                reservationKey,
                item.orderId(),
                item.warehouse(),
                item.sku(),
                item.quantity());

        updated = jdbc.update(
                "UPDATE demo_order_item SET status = 'RESERVED' "
                        + "WHERE order_id = ? AND sku = ? AND status = 'PENDING'",
                item.orderId(),
                item.sku());
        if (updated != 1) {
            throw new LoomException("Order item cannot be reserved: " + item.sku());
        }
    }

    @Transactional
    public void releaseStock(String reservationKey) {
        List<Reservation> reservations = jdbc.query(
                "SELECT order_id, warehouse, sku, quantity, status "
                        + "FROM demo_stock_reservation WHERE reservation_key = ?",
                (rs, rowNum) -> new Reservation(
                        rs.getString("order_id"),
                        rs.getString("warehouse"),
                        rs.getString("sku"),
                        rs.getInt("quantity"),
                        rs.getString("status")),
                reservationKey);
        if (reservations.isEmpty()) {
            throw new LoomException("Stock reservation not found: " + reservationKey);
        }

        Reservation reservation = reservations.get(0);
        if ("RELEASED".equals(reservation.status())) {
            return;
        }

        int updated = jdbc.update(
                "UPDATE demo_stock_reservation SET status = 'RELEASED' "
                        + "WHERE reservation_key = ? AND status = 'HELD'",
                reservationKey);
        if (updated == 0) {
            List<String> currentStatus = jdbc.query(
                    "SELECT status FROM demo_stock_reservation WHERE reservation_key = ?",
                    (rs, rowNum) -> rs.getString("status"),
                    reservationKey);
            if (!currentStatus.isEmpty() && "RELEASED".equals(currentStatus.get(0))) {
                return;
            }
            throw new LoomException("Stock reservation could not be released: " + reservationKey);
        }

        updated = jdbc.update(
                "UPDATE demo_inventory SET available_quantity = available_quantity + ? "
                        + "WHERE warehouse = ? AND sku = ?",
                reservation.quantity(),
                reservation.warehouse(),
                reservation.sku());
        if (updated != 1) {
            throw new LoomException("Inventory row missing while releasing " + reservationKey);
        }

        updated = jdbc.update(
                "UPDATE demo_order_item SET status = 'PENDING' "
                        + "WHERE order_id = ? AND sku = ? AND status = 'RESERVED'",
                reservation.orderId(),
                reservation.sku());
        if (updated != 1) {
            throw new LoomException("Order item is not reserved: " + reservation.sku());
        }
        tryCancelOrderAfterCompensation(reservation.orderId());
    }

    @Transactional
    public void packItem(OrderItem item) {
        String itemStatus = itemStatus(item.orderId(), item.sku());
        if ("PACKED".equals(itemStatus) || "SHIPPED".equals(itemStatus)) {
            return;
        }
        List<Boolean> stationStatus = jdbc.query(
                "SELECT online FROM demo_packing_station WHERE warehouse = ?",
                (rs, rowNum) -> rs.getBoolean("online"),
                item.warehouse());
        if (stationStatus.isEmpty()) {
            throw new LoomException("No packing station configured at " + item.warehouse());
        }
        if (!stationStatus.get(0)) {
            throw new LoomException("Packing station is offline at " + item.warehouse());
        }

        int updated = jdbc.update(
                "UPDATE demo_order_item SET status = 'PACKED' "
                        + "WHERE order_id = ? AND sku = ? AND status = 'RESERVED'",
                item.orderId(),
                item.sku());
        if (updated != 1) {
            throw new LoomException("Order item cannot be packed: " + item.sku());
        }
    }

    @Transactional
    public void unpackItem(OrderItem item) {
        int updated = jdbc.update(
                "UPDATE demo_order_item SET status = 'RESERVED' "
                        + "WHERE order_id = ? AND sku = ? AND status = 'PACKED'",
                item.orderId(),
                item.sku());
        if (updated == 0 && !"RESERVED".equals(itemStatus(item.orderId(), item.sku()))) {
            throw new LoomException("Order item cannot be unpacked: " + item.sku());
        }
    }

    @Transactional
    public void shipItem(OrderItem item) {
        int updated = jdbc.update(
                "UPDATE demo_order_item SET status = 'SHIPPED' "
                        + "WHERE order_id = ? AND sku = ? AND status = 'PACKED'",
                item.orderId(),
                item.sku());
        if (updated == 0 && !"SHIPPED".equals(itemStatus(item.orderId(), item.sku()))) {
            throw new LoomException("Order item is not packed for shipment: " + item.sku());
        }
        markOrderShippedIfComplete(item.orderId());
    }

    @Transactional
    public void voidShipment(OrderItem item) {
        int updated = jdbc.update(
                "UPDATE demo_order_item SET status = 'PACKED' "
                        + "WHERE order_id = ? AND sku = ? AND status = 'SHIPPED'",
                item.orderId(),
                item.sku());
        if (updated == 0 && !"PACKED".equals(itemStatus(item.orderId(), item.sku()))) {
            throw new LoomException("Shipment cannot be voided for item: " + item.sku());
        }
    }

    @Transactional
    public void cancelOrderAfterCompensation(String orderId) {
        if (!tryCancelOrderAfterCompensation(orderId) && !"CANCELLED".equals(orderStatus(orderId))) {
            throw new LoomException("Order compensation is incomplete: " + orderId);
        }
    }

    private boolean tryCancelOrderAfterCompensation(String orderId) {
        int updated = jdbc.update(
                "UPDATE demo_order SET status = 'CANCELLED' "
                        + "WHERE order_id = ? AND status = 'PROCESSING' "
                        + "AND EXISTS (SELECT 1 FROM demo_payment WHERE order_id = ?) "
                        + "AND NOT EXISTS (SELECT 1 FROM demo_payment "
                        + "WHERE order_id = ? AND status = 'CHARGED') "
                        + "AND EXISTS (SELECT 1 FROM demo_order_item WHERE order_id = ?) "
                        + "AND NOT EXISTS (SELECT 1 FROM demo_order_item "
                        + "WHERE order_id = ? AND status <> 'PENDING')",
                orderId,
                orderId,
                orderId,
                orderId,
                orderId);
        return updated == 1;
    }

    public void logSnapshot(String orderId) {
        log.info("DEMO ORDER [{}]: status={}", orderId, orderStatus(orderId));
        jdbc.query(
                "SELECT payment_id, amount_cents, status, gateway_reference, refund_reference "
                        + "FROM demo_payment WHERE order_id = ? ORDER BY payment_id",
                (rs, rowNum) -> new PaymentSnapshot(
                        rs.getString("payment_id"),
                        rs.getLong("amount_cents"),
                        rs.getString("status"),
                        rs.getString("gateway_reference"),
                        rs.getString("refund_reference")),
                orderId).forEach(payment -> log.info(
                        "DEMO PAYMENT [{}]: amount={} cents, status={}, chargeRef={}, refundRef={}",
                        payment.paymentId(),
                        payment.amountCents(),
                        payment.status(),
                        payment.gatewayReference(),
                        payment.refundReference()));
        jdbc.query(
                "SELECT i.sku, i.quantity, i.status, v.available_quantity "
                        + "FROM demo_order_item i JOIN demo_inventory v "
                        + "ON v.warehouse = i.warehouse AND v.sku = i.sku "
                        + "WHERE i.order_id = ? ORDER BY i.sku",
                (rs, rowNum) -> new ItemSnapshot(
                        rs.getString("sku"),
                        rs.getInt("quantity"),
                        rs.getString("status"),
                        rs.getInt("available_quantity")),
                orderId).forEach(item -> log.info(
                        "DEMO ITEM [{}]: quantity={}, status={}, stockAvailable={}",
                        item.sku(),
                        item.quantity(),
                        item.status(),
                        item.stockAvailable()));
        jdbc.query(
                "SELECT reservation_key, sku, quantity, status "
                        + "FROM demo_stock_reservation WHERE order_id = ? ORDER BY reservation_key",
                (rs, rowNum) -> new ReservationSnapshot(
                        rs.getString("reservation_key"),
                        rs.getString("sku"),
                        rs.getInt("quantity"),
                        rs.getString("status")),
                orderId).forEach(reservation -> log.info(
                        "DEMO RESERVATION [{}]: {} x {} status={}",
                        reservation.reservationKey(),
                        reservation.quantity(),
                        reservation.sku(),
                        reservation.status()));
    }

    private String paymentStatus(String orderId, String paymentId) {
        return jdbc.query(
                "SELECT status FROM demo_payment WHERE order_id = ? AND payment_id = ?",
                rs -> rs.next() ? rs.getString("status") : null,
                orderId,
                paymentId);
    }

    private String itemStatus(String orderId, String sku) {
        return jdbc.query(
                "SELECT status FROM demo_order_item WHERE order_id = ? AND sku = ?",
                rs -> rs.next() ? rs.getString("status") : null,
                orderId,
                sku);
    }

    private String orderStatus(String orderId) {
        return jdbc.query(
                "SELECT status FROM demo_order WHERE order_id = ?",
                rs -> rs.next() ? rs.getString("status") : null,
                orderId);
    }

    private void markOrderShippedIfComplete(String orderId) {
        jdbc.queryForObject(
                "SELECT order_id FROM demo_order WHERE order_id = ? FOR UPDATE",
                String.class,
                orderId);
        jdbc.update(
                "UPDATE demo_order o SET status = 'SHIPPED' "
                        + "WHERE o.order_id = ? AND o.status = 'PROCESSING' "
                        + "AND EXISTS (SELECT 1 FROM demo_payment p WHERE p.order_id = o.order_id) "
                        + "AND NOT EXISTS (SELECT 1 FROM demo_payment p "
                        + "WHERE p.order_id = o.order_id AND p.status <> 'CHARGED') "
                        + "AND EXISTS (SELECT 1 FROM demo_order_item i WHERE i.order_id = o.order_id) "
                        + "AND NOT EXISTS (SELECT 1 FROM demo_order_item i "
                        + "WHERE i.order_id = o.order_id AND i.status <> 'SHIPPED')",
                orderId);
    }

    public record PaymentPlan(String paymentId, long amountCents) {
    }

    public record OrderItem(String orderId, String sku, String warehouse, int quantity) {
    }

    private record Reservation(
            String orderId,
            String warehouse,
            String sku,
            int quantity,
            String status) {
    }

    private record PaymentSnapshot(
            String paymentId,
            long amountCents,
            String status,
            String gatewayReference,
            String refundReference) {
    }

    private record ItemSnapshot(
            String sku,
            int quantity,
            String status,
            int stockAvailable) {
    }

    private record ReservationSnapshot(
            String reservationKey,
            String sku,
            int quantity,
            String status) {
    }
}
