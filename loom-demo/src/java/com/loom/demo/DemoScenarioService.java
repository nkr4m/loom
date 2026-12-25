package com.loom.demo;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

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
                    List.of("Partial fulfillment failure", "Bottom-up compensation", "Order ends cancelled"))
    );

    private final JdbcTemplate jdbc;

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
