package com.loom.saga.repository;

import com.loom.common.model.FailurePolicy;
import com.loom.common.model.SagaEventType;
import com.loom.common.model.SagaNodeState;
import com.loom.saga.model.SagaNode;
import com.loom.saga.model.SagaNodeEvent;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(classes = LoomSagaTestConfig.class)
@ActiveProfiles("local-test")
class SagaLeaseFencingLocalIntegrationTest {

    @DynamicPropertySource
    static void registerDatasourceProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url",
                () -> System.getProperty("loom.test.db.url", "jdbc:postgresql://localhost:5432/loom"));
        registry.add("spring.datasource.username",
                () -> System.getProperty("loom.test.db.user", "loom"));
        registry.add("spring.datasource.password",
                () -> System.getProperty("loom.test.db.password", "loom"));
        registry.add("spring.jpa.hibernate.ddl-auto", () -> "validate");
        registry.add("loom.recovery.enabled", () -> "false");
    }

    @Autowired
    private SagaNodeStore store;

    @Autowired
    private SagaNodeRepository nodeRepository;

    @Autowired
    private SagaNodeEventRepository eventRepository;

    private String rootPathKey;
    private String nodePathKey;

    @BeforeEach
    void setUp() {
        String runId = UUID.randomUUID().toString().substring(0, 8);
        rootPathKey = "wf-fencing-local-" + runId;
        nodePathKey = rootPathKey + "::step-1";

        SagaNode root = new SagaNode(
                rootPathKey,
                "ROOT",
                0,
                0,
                FailurePolicy.ABORT_WORKFLOW,
                0,
                "{}");
        SagaNode step = new SagaNode(
                nodePathKey,
                "RESERVE_INVENTORY",
                1,
                0,
                FailurePolicy.IGNORE_AND_PROCEED,
                2,
                "{\"sku\":\"SKU-1\"}");
        store.saveAll(List.of(root, step));
    }

    @AfterEach
    void tearDown() {
        if (rootPathKey == null) {
            return;
        }
        eventRepository.deleteAll(store.findNodeHistory(nodePathKey));
        eventRepository.deleteAll(store.findNodeHistory(rootPathKey));
        nodeRepository.findByPathKey(nodePathKey).ifPresent(nodeRepository::delete);
        nodeRepository.findByPathKey(rootPathKey).ifPresent(nodeRepository::delete);
    }

    @Test
    void leaseTheft_fencesStaleHeartbeatAndRejectsStaleCompletion() throws Exception {
        String workerA = "worker-a";
        String workerB = "worker-b";
        String workerC = "worker-c";

        Instant expiredLease = Instant.now().minus(Duration.ofSeconds(10));
        assertThat(store.claimWithLease(
                nodePathKey,
                SagaNodeState.PENDING,
                SagaNodeState.RUNNING,
                workerA,
                expiredLease)).isTrue();

        Instant workerBExpiry = Instant.now().plus(Duration.ofSeconds(30));
        Instant workerCExpiry = Instant.now().plus(Duration.ofSeconds(30));

        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Callable<Boolean> stealByB = () -> store.stealExpiredLease(
                    nodePathKey, SagaNodeState.RUNNING, workerB, workerBExpiry);
            Callable<Boolean> stealByC = () -> store.stealExpiredLease(
                    nodePathKey, SagaNodeState.RUNNING, workerC, workerCExpiry);

            List<Future<Boolean>> results = pool.invokeAll(List.of(stealByB, stealByC));
            long winners = results.stream().filter(f -> {
                try {
                    return f.get();
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }).count();

            assertThat(winners).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }

        SagaNode afterSteal = store.findByPathKey(nodePathKey).orElseThrow();
        String owner = afterSteal.getLockedBy();
        String staleWorker = workerB.equals(owner) ? workerC : workerB;
        assertThat(owner).isIn(workerB, workerC);
        assertThat(afterSteal.getLeaseExpiresAt()).isAfter(Instant.now().plusSeconds(15));

        Instant leaseBeforeStaleHeartbeat = afterSteal.getLeaseExpiresAt();

        int renewedByA = store.renewLeases(
                List.of(nodePathKey), workerA, Instant.now().plus(Duration.ofMinutes(5)));
        assertThat(renewedByA).isZero();

        SagaNode afterHeartbeat = store.findByPathKey(nodePathKey).orElseThrow();
        assertThat(afterHeartbeat.getLockedBy()).isEqualTo(owner);
        assertThat(afterHeartbeat.getLeaseExpiresAt()).isEqualTo(leaseBeforeStaleHeartbeat);

        assertThat(store.completeNode(nodePathKey, workerA, 1, "{\"ok\":true}", null)).isFalse();
        assertThat(store.transitionStateWithEvent(
                nodePathKey, workerA, SagaNodeState.RUNNING, SagaNodeState.FAILED, 1, "late boom", null))
                .isFalse();
        assertThat(store.completeNode(nodePathKey, staleWorker, 1, "{\"ok\":false}", null)).isFalse();

        assertThat(store.completeNode(nodePathKey, owner, 1, "{\"ok\":true}", "{\"durationMs\":12}")).isTrue();

        SagaNode completed = store.findByPathKey(nodePathKey).orElseThrow();
        assertThat(completed.getState()).isEqualTo(SagaNodeState.COMPLETED);
        assertThat(completed.getLockedBy()).isNull();
        assertThat(completed.getLeaseExpiresAt()).isNull();

        List<SagaNodeEvent> history = store.findNodeHistory(nodePathKey);
        long completedEvents = history.stream()
                .filter(e -> e.getEventType() == SagaEventType.NODE_COMPLETED)
                .count();
        assertThat(completedEvents).isEqualTo(1);
    }

    @Test
    void expiredLeaseStillOwnedByWorker_rejectsCompletionBeforeSteal() {
        String workerA = "worker-a";
        Instant alreadyExpired = Instant.now().minus(Duration.ofSeconds(1));

        assertThat(store.claimWithLease(
                nodePathKey,
                SagaNodeState.PENDING,
                SagaNodeState.RUNNING,
                workerA,
                alreadyExpired)).isTrue();

        assertThat(store.completeNode(nodePathKey, workerA, 1, "{\"late\":true}", null)).isFalse();

        SagaNode current = store.findByPathKey(nodePathKey).orElseThrow();
        assertThat(current.getState()).isEqualTo(SagaNodeState.RUNNING);
        assertThat(current.getLockedBy()).isEqualTo(workerA);
    }
}