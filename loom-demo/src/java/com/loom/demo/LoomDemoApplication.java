package com.loom.demo;

import com.loom.saga.api.LoomClient;
import com.loom.saga.model.SagaNode;
import com.loom.saga.repository.SagaNodeRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.autoconfigure.domain.EntityScan;
import org.springframework.data.jpa.repository.config.EnableJpaRepositories;

import java.util.List;

@SpringBootApplication(scanBasePackages = {"com.loom.saga", "com.loom.demo"})
@EntityScan(basePackages = "com.loom.saga.model")
@EnableJpaRepositories(basePackages = "com.loom.saga.repository")
public class LoomDemoApplication implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(LoomDemoApplication.class);

    private final LoomClient loomClient;
    private final SagaNodeRepository repository;

    public LoomDemoApplication(LoomClient loomClient, SagaNodeRepository repository) {
        this.loomClient = loomClient;
        this.repository = repository;
    }

    public static void main(String[] args) {
        SpringApplication.run(LoomDemoApplication.class, args);
    }

    @Override
    public void run(String... args) {
        log.info("=========================================================");
        log.info("STARTING 3-LEVEL LOOM SAGA DEMO");
        log.info("=========================================================");

        try {
            loomClient.startWorkflow("ORDER_CHECKOUT_ROOT", "{\"orderId\":\"ORD-2026\"}").join();
            log.info("WORKFLOW COMPLETED SUCCESSFULLY");
        } catch (Exception e) {
            log.error("WORKFLOW ABORTED (Expected): {}", e.getMessage());
        }

        printDatabaseSnapshot();
    }

    private void printDatabaseSnapshot() {
        List<SagaNode> nodes = repository.findAll();
        log.info("=========================================================");
        log.info("POSTGRES SAGA_NODE SNAPSHOT ({} rows)", nodes.size());
        log.info("=========================================================");
        for (SagaNode n : nodes) {
            log.info("id={} | depth={} | seq={} | retries={}/{} | state={} | type={} | path={}",
                    n.getId(),
                    n.getDepth(),
                    n.getSequenceOrder(),
                    n.getRetryCount(),
                    n.getMaxRetries(),
                    n.getState(),
                    n.getNodeType(),
                    n.getPathKey());
        }
    }
}