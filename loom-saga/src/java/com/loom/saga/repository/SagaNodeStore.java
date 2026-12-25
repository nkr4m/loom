package com.loom.saga.repository;

import com.loom.common.model.SagaNodeState;
import com.loom.saga.model.SagaNode;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Propagation;
import org.springframework.transaction.annotation.Transactional;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Service
public class SagaNodeStore {

    private final SagaNodeRepository repository;

    public SagaNodeStore(SagaNodeRepository repository) {
        this.repository = repository;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public SagaNode save(SagaNode node) {
        return repository.saveAndFlush(node);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public List<SagaNode> saveAll(List<SagaNode> nodes) {
        return repository.saveAllAndFlush(nodes);
    }

    @Transactional(readOnly = true)
    public Optional<SagaNode> findByPathKey(String pathKey) {
        return repository.findByPathKey(pathKey);
    }

    @Transactional(readOnly = true)
    public List<SagaNode> findDirectChildren(SagaNode parent) {
        return repository.findDirectChildren(parent.getPathKey(), parent.getDepth() + 1);
    }

    @Transactional(readOnly = true)
    public List<SagaNode> findDescendantsByStateBottomUp(String ancestorPathKey, SagaNodeState state) {
        return repository.findDescendantsByStateBottomUp(ancestorPathKey, state);
    }

    @Transactional(readOnly = true)
    public List<SagaNode> findWorkflowTree(String rootPathKey) {
        return repository.findWorkflowTree(rootPathKey);
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean transitionState(String pathKey, SagaNodeState expected, SagaNodeState target) {
        return repository.transitionStateAtomically(pathKey, expected, target, Instant.now()) == 1;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public boolean transitionStateWithError(
            String pathKey,
            SagaNodeState expected,
            SagaNodeState target,
            String errorMessage) {
        return repository.transitionStateWithErrorAtomically(
                pathKey, expected, target, errorMessage, Instant.now()) == 1;
    }

    @Transactional(propagation = Propagation.REQUIRES_NEW)
    public void recordRetryAttempt(String pathKey, String errorMessage) {
        repository.recordRetryAttempt(pathKey, errorMessage, Instant.now());
    }
}