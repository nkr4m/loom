package com.loom.demo;

import com.loom.saga.api.LoomClient;
import com.loom.saga.model.SagaNode;
import com.loom.saga.repository.SagaNodeRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.util.UriComponentsBuilder;

import java.util.List;
import java.util.concurrent.CompletionException;

@RestController
@RequestMapping("/api/demo/scenarios")
public class DemoScenarioController {

    private static final Logger log = LoggerFactory.getLogger(DemoScenarioController.class);
    private static final String ROOT_NODE_TYPE = "ORDER_CHECKOUT_ROOT";

    private final DemoScenarioService scenarioService;
    private final LoomClient loomClient;
    private final SagaNodeRepository nodeRepository;

    public DemoScenarioController(
            DemoScenarioService scenarioService,
            LoomClient loomClient,
            SagaNodeRepository nodeRepository) {
        this.scenarioService = scenarioService;
        this.loomClient = loomClient;
        this.nodeRepository = nodeRepository;
    }

    @GetMapping
    public List<DemoScenarioService.Scenario> listScenarios() {
        return scenarioService.listScenarios();
    }

    @PostMapping("/{scenarioId}/run")
    public ResponseEntity<ScenarioRun> runScenario(@PathVariable String scenarioId) {
        DemoScenarioService.PreparedOrder prepared = scenarioService.prepareScenario(scenarioId);

        if ("sweeper-recovery".equals(scenarioId)) {
            String rootPathKey = scenarioService.prepareSweeperRecovery(prepared);
            return ResponseEntity.accepted().body(new ScenarioRun(
                    scenarioId,
                    prepared.scenario().title(),
                    prepared.orderId(),
                    rootPathKey,
                    UriComponentsBuilder.fromPath("/api/sagas/details")
                            .queryParam("rootPathKey", rootPathKey)
                            .build()
                            .encode()
                            .toUriString()));
        }

        String payload = DemoTaskPayload.write(new DemoTaskPayload.Order(prepared.orderId()));
        var completion = loomClient.startWorkflow(ROOT_NODE_TYPE, payload);

        SagaNode root = nodeRepository.findAll().stream()
                .filter(node -> node.getDepth() == 0)
                .filter(node -> ROOT_NODE_TYPE.equals(node.getNodeType()))
                .filter(node -> payload.equals(node.getPayload()))
                .findFirst()
                .orElseThrow(() -> new IllegalStateException("Started workflow root was not persisted"));

        completion.whenComplete((ignored, error) -> {
            if (error != null) {
                Throwable cause = error instanceof CompletionException && error.getCause() != null
                        ? error.getCause()
                        : error;
                log.info("Demo scenario [{}] finished with saga failure: {}",
                        scenarioId,
                        cause.getMessage());
            }
        });

        return ResponseEntity.accepted().body(new ScenarioRun(
                scenarioId,
                prepared.scenario().title(),
                prepared.orderId(),
                root.getPathKey(),
                UriComponentsBuilder.fromPath("/api/sagas/details")
                        .queryParam("rootPathKey", root.getPathKey())
                        .build()
                        .encode()
                        .toUriString()));
    }

    public record ScenarioRun(
            String scenarioId,
            String title,
            String orderId,
            String rootPathKey,
            String detailsUrl) {
    }
}
