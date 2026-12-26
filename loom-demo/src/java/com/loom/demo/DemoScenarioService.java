package com.loom.demo;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Service
public class DemoScenarioService {

    private static final List<Scenario> SCENARIOS = List.of(
            new Scenario(
                    "successful-checkout",
                    "Commerce",
                    "Checkout complete",
                    "Take a multi-item order from payment through fulfillment.",
                    "Expected: every payment and item completes; the order is shipped.",
                    List.of("Parallel payment batch", "Sequential reserve, pack, and ship", "Two products")),
            new Scenario(
                    "payment-retry",
                    "Resilience",
                    "Payment retry",
                    "Simulate one payment gateway 503, then recover on retry.",
                    "Expected: the failed attempt is recorded and the payment succeeds on retry.",
                    List.of("Transient gateway failure", "Retry history in the timeline", "Checkout completes")),
            new Scenario(
                    "fulfillment-compensation",
                    "Resilience",
                    "Fulfillment rollback",
                    "Fail the second packing station after the first item ships.",
                    "Expected: shipped work is voided, stock is released, and charged payments are refunded.",
                    List.of("Partial fulfillment failure", "Bottom-up compensation", "Order ends cancelled")),
            new Scenario(
                    "sweeper-recovery",
                    "Resilience",
                    "Sweeper recovery",
                    "Seed an in-progress fulfillment workflow with an expired worker lease.",
                    "Expected: the recovery sweeper detects the expired root and resumes unfinished work.",
                    List.of("Expired RUNNING lease", "Automatic lease theft", "Mid-batch recovery"))
    );

    private final JdbcTemplate jdbc;

    private static final String INSERT_NODE_SQL = """
            INSERT INTO saga_node (
                version, path_key, node_type, depth, sequence_order,
                state, failure_policy, batch_mode, max_concurrency,
                retry_count, max_retries, locked_by, lease_expires_at,
                payload_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    public DemoScenarioService(JdbcTemplate jdbc) {
        this.jdbc = jdbc;
    }

    public List<Scenario> listScenarios() {
        return SCENARIOS;
    }

    public Scenario getScenario(String scenarioId) {
        return SCENARIOS.stream()
                .filter(scenario -> scenario.id().equals(scenarioId))
                .findFirst()
                .orElseThrow(() -> new ResponseStatusException(
                        HttpStatus.NOT_FOUND, "Unknown demo scenario: " + scenarioId));
    }

    @Transactional
    public PreparedOrder prepareScenario(String scenarioId) {
        Scenario scenario = getScenario(scenarioId);
        String runId = UUID.randomUUID().toString().replace("-", "").substring(0, 12).toUpperCase();
        String orderId = "ORD-" + runId;
        String warehousePrefix = "WH-" + runId;

        jdbc.update(
                "INSERT INTO demo_order (order_id, status) VALUES (?, 'PENDING')",
                orderId);

        int paymentCount = scenarioId.equals("successful-checkout") ? 3 : 2;
        for (int index = 1; index <= paymentCount; index++) {
            int retryFailures = scenarioId.equals("payment-retry") && index == 2 ? 1 : 0;
            jdbc.update(
                    "INSERT INTO demo_payment "
                            + "(payment_id, order_id, amount_cents, status, retry_failures_remaining) "
                            + "VALUES (?, ?, ?, 'PENDING', ?)",
                    orderId + "-PAY-" + index,
                    orderId,
                    5900L * index,
                    retryFailures);
        }

        boolean rollbackScenario = scenarioId.equals("fulfillment-compensation");
        int itemCount = scenarioId.equals("payment-retry") ? 1 : 2;
        for (int index = 1; index <= itemCount; index++) {
            String sku = index == 1 ? "SKU-ALPHA" : "SKU-BETA";
            String warehouse = warehousePrefix + "-" + index;
            boolean stationOnline = !rollbackScenario || index == 1;

            jdbc.update(
                    "INSERT INTO demo_inventory (warehouse, sku, available_quantity) VALUES (?, ?, 5)",
                    warehouse,
                    sku);
            jdbc.update(
                    "INSERT INTO demo_packing_station (warehouse, online) VALUES (?, ?)",
                    warehouse,
                    stationOnline);
            jdbc.update(
                    "INSERT INTO demo_order_item "
                            + "(order_id, sku, warehouse, quantity, status) "
                            + "VALUES (?, ?, ?, 1, 'PENDING')",
                    orderId,
                    sku,
                    warehouse);
        }

        return new PreparedOrder(orderId, scenario);
    }

    public String prepareSweeperRecovery(PreparedOrder prepared) {
        String runId = UUID.randomUUID().toString().replace("-", "").substring(0, 8);
        String rootPathKey = "FULFILLMENT_BATCH::sweeper-" + runId;
        Timestamp expired = Timestamp.from(Instant.now().minusSeconds(120));
        Timestamp now = Timestamp.from(Instant.now());

        DemoTaskPayload.Item firstItem = new DemoTaskPayload.Item(
                prepared.orderId(), "SKU-ALPHA", "WH-" + runId + "-1", 1);
        DemoTaskPayload.Item stuckItem = new DemoTaskPayload.Item(
                prepared.orderId(), "SKU-ALPHA", "WH-" + runId + "-1", 1);
        DemoTaskPayload.Item pendingItem = new DemoTaskPayload.Item(
                prepared.orderId(), "SKU-BETA", "WH-" + runId + "-2", 1);

        insertNode(rootPathKey, "FULFILLMENT_BATCH", 0, 0,
                "RUNNING", "ABORT_PARENT", "SEQUENTIAL", null,
                0, 3, "dead-sweeper-worker", expired,
                DemoTaskPayload.write(new DemoTaskPayload.Order(prepared.orderId())), now);

        insertNode(rootPathKey + "::step-1-reserve", "RESERVE_STOCK", 1, 0,
                "COMPLETED", "ABORT_PARENT", null, null,
                0, 3, null, null,
                DemoTaskPayload.write(firstItem), now);

        insertNode(rootPathKey + "::step-2-ship-a", "SHIP_ORDER", 1, 1,
                "RUNNING", "ABORT_PARENT", null, null,
                1, 3, "dead-sweeper-worker", expired,
                DemoTaskPayload.write(stuckItem), now);

        insertNode(rootPathKey + "::step-3-ship-b", "SHIP_ORDER", 1, 2,
                "PENDING", "ABORT_PARENT", null, null,
                0, 3, null, null,
                DemoTaskPayload.write(pendingItem), now);

        jdbc.update(
                "UPDATE demo_order SET status = 'PROCESSING' "
                        + "WHERE order_id = ? AND status = 'PENDING'",
                prepared.orderId());
        jdbc.update(
                "UPDATE demo_order_item SET status = 'PACKED' "
                        + "WHERE order_id = ?",
                prepared.orderId());

        return rootPathKey;
    }

    private void insertNode(
            String pathKey, String nodeType, int depth, int sequence,
            String state, String failurePolicy, String batchMode, Integer maxConcurrency,
            int retryCount, int maxRetries, String lockedBy, Timestamp leaseExpiresAt,
            String payload, Timestamp now) {
        jdbc.update(
                INSERT_NODE_SQL,
                0L, pathKey, nodeType, depth, sequence,
                state, failurePolicy, batchMode, maxConcurrency,
                retryCount, maxRetries, lockedBy, leaseExpiresAt,
                payload, now, now);
    }

    public record Scenario(
            String id,
            String category,
            String title,
            String description,
            String expectedOutcome,
            List<String> highlights) {
    }

    public record PreparedOrder(String orderId, Scenario scenario) {
    }
}
