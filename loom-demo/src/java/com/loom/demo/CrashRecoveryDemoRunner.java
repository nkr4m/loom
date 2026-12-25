package com.loom.demo;

import com.loom.common.model.SagaNodeState;
import com.loom.saga.api.LoomClient;
import com.loom.saga.model.SagaNode;
import com.loom.saga.model.SagaNodeEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Component;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

@Component
@ConditionalOnProperty(name = "loom.demo.recovery-test", havingValue = "true")
public class CrashRecoveryDemoRunner implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(CrashRecoveryDemoRunner.class);

    private static final String INSERT_NODE_SQL = """
            INSERT INTO saga_node (
                version, path_key, node_type, depth, sequence_order,
                state, failure_policy, batch_mode, max_concurrency,
                retry_count, max_retries, locked_by, lease_expires_at,
                payload_json, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    private final JdbcTemplate jdbcTemplate;
    private final LoomClient loomClient;

    public CrashRecoveryDemoRunner(JdbcTemplate jdbcTemplate, LoomClient loomClient) {
        this.jdbcTemplate = jdbcTemplate;
        this.loomClient = loomClient;
    }

    @Override
    public void run(String... args) throws Exception {
        String forwardRoot = seedMidBatchForwardCrash();
        String compensationRoot = seedStuckCompensationCrash();

        log.info("=== Seeded 2 crashed workflows. Waiting for SagaRecoverySweeper... ===");
        waitForTerminalState(forwardRoot, 15_000);
        waitForTerminalState(compensationRoot, 15_000);

        printReport("SCENARIO 1: MID-BATCH FORWARD CRASH", forwardRoot);
        printReport("SCENARIO 2: STUCK COMPENSATING LEAF CRASH", compensationRoot);
    }

    private String seedMidBatchForwardCrash() {
        String root = "FULFILLMENT_BATCH::crash-fwd-" + UUID.randomUUID().toString().substring(0, 6);
        Timestamp expired = Timestamp.from(Instant.now().minusSeconds(120));
        Timestamp now = Timestamp.from(Instant.now());

        // Parent: RUNNING with expired lease, SEQUENTIAL policy
        insertNode(root, "FULFILLMENT_BATCH", 0, 0,
                "RUNNING", "ABORT_PARENT", "SEQUENTIAL", null,
                0, 3, "dead-worker-1", expired, "{\"warehouse\":\"DEL-01\"}", now);

        // Child 0: already COMPLETED (must NOT be re-executed)
        insertNode(root + "::step-1-reserve", "RESERVE_STOCK", 1, 0,
                "COMPLETED", "ABORT_PARENT", null, null,
                0, 3, null, null, "{\"sku\":\"LAPTOP-1\"}", now);

        // Child 1: stuck RUNNING at retry_count=2 (must resume at attempt 3/4, NOT 1/4)
        insertNode(root + "::step-2-ship-a", "SHIP_ORDER", 1, 1,
                "RUNNING", "ABORT_PARENT", null, null,
                2, 3, "dead-worker-1", expired, "{\"sku\":\"LAPTOP-1-A\"}", now);

        // Child 2: still PENDING (must run AFTER step-2-ship-a completes)
        insertNode(root + "::step-3-ship-b", "SHIP_ORDER", 1, 2,
                "PENDING", "ABORT_PARENT", null, null,
                0, 3, null, null, "{\"sku\":\"LAPTOP-1-B\"}", now);

        return root;
    }

    private String seedStuckCompensationCrash() {
        String root = "FULFILLMENT_BATCH::crash-comp-" + UUID.randomUUID().toString().substring(0, 6);
        Timestamp expired = Timestamp.from(Instant.now().minusSeconds(120));
        Timestamp now = Timestamp.from(Instant.now());

        // Parent: RUNNING with expired lease
        insertNode(root, "FULFILLMENT_BATCH", 0, 0,
                "RUNNING", "ABORT_PARENT", "SEQUENTIAL", null,
                0, 3, "dead-worker-2", expired, "{\"warehouse\":\"DEL-01\"}", now);

        // Child 0: stuck COMPENSATING (must finish rollback -> COMPENSATED)
        insertNode(root + "::step-1-reserve", "RESERVE_STOCK", 1, 0,
                "COMPENSATING", "ABORT_PARENT", null, null,
                0, 3, "dead-worker-2", expired, "{\"sku\":\"PHONE-9\"}", now);

        // Child 1: already FAILED
        insertNode(root + "::step-2-pack", "PACK_ITEM_FAIL", 1, 1,
                "FAILED", "ABORT_PARENT", null, null,
                1, 1, null, null, "{\"sku\":\"PHONE-9\"}", now);

        // Child 2: still PENDING (must be marked ABORTED, never executed)
        insertNode(root + "::step-3-ship", "SHIP_ORDER", 1, 2,
                "PENDING", "ABORT_PARENT", null, null,
                0, 3, null, null, "{\"sku\":\"PHONE-9\"}", now);

        return root;
    }

    private void insertNode(
            String pathKey, String nodeType, int depth, int seq,
            String state, String failurePolicy, String batchMode, Integer maxConcurrency,
            int retryCount, int maxRetries, String lockedBy, Timestamp leaseExpiresAt,
            String payload, Timestamp now) {
        jdbcTemplate.update(
                INSERT_NODE_SQL,
                0L, pathKey, nodeType, depth, seq,
                state, failurePolicy, batchMode, maxConcurrency,
                retryCount, maxRetries, lockedBy, leaseExpiresAt,
                payload, now, now
        );
    }

    private void waitForTerminalState(String rootPathKey, long timeoutMs) throws InterruptedException {
        long deadline = System.currentTimeMillis() + timeoutMs;
        while (System.currentTimeMillis() < deadline) {
            List<SagaNode> tree = loomClient.getWorkflowTree(rootPathKey);
            if (!tree.isEmpty()) {
                SagaNodeState rootState = tree.get(0).getState();
                if (rootState.isTerminal()) {
                    return;
                }
            }
            Thread.sleep(500);
        }
        log.warn("Timed out waiting for [{}] to reach terminal state!", rootPathKey);
    }

    private void printReport(String title, String rootPathKey) {
        log.info("\n================ {} ================", title);
        for (SagaNode node : loomClient.getWorkflowTree(rootPathKey)) {
            log.info("  [{}] state={} retries={}/{} lockedBy={}",
                    node.getPathKey(), node.getState(), node.getRetryCount(),
                    node.getMaxRetries(), node.getLockedBy());
        }
        log.info("--- Event Timeline ---");
        for (SagaNodeEvent event : loomClient.getWorkflowTimeline(rootPathKey)) {
            log.info("  #{} {} | {} | attempt={} | msg={}",
                    event.getId(), event.getEventType(), event.getPathKey(),
                    event.getAttempt(), event.getMessage());
        }
    }
}