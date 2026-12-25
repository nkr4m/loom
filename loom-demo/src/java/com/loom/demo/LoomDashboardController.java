package com.loom.demo;

import com.loom.saga.model.SagaNode;
import com.loom.saga.model.SagaNodeEvent;
import com.loom.saga.repository.SagaNodeEventRepository;
import com.loom.saga.repository.SagaNodeRepository;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Comparator;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/sagas")
public class LoomDashboardController {

    private final SagaNodeRepository nodeRepository;
    private final SagaNodeEventRepository eventRepository;

    public LoomDashboardController(
            SagaNodeRepository nodeRepository,
            SagaNodeEventRepository eventRepository) {
        this.nodeRepository = nodeRepository;
        this.eventRepository = eventRepository;
    }

    @GetMapping
    public List<SagaNode> listWorkflows() {
        return nodeRepository.findAll().stream()
                .filter(n -> n.getDepth() == 0)
                .sorted(Comparator.comparing(SagaNode::getId).reversed())
                .toList();
    }

    @GetMapping("/details")
    public Map<String, Object> getWorkflowDetails(@RequestParam String rootPathKey) {
        List<SagaNode> nodes = nodeRepository.findWorkflowTree(rootPathKey);
        List<SagaNodeEvent> events = eventRepository.findByRootPathKeyOrderByIdAsc(rootPathKey);
        return Map.of(
                "nodes", nodes,
                "events", events
        );
    }
}