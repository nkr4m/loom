package com.loom.saga.repository;

import com.loom.common.model.SagaNodeState;
import com.loom.saga.model.SagaNode;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.List;
import java.util.Optional;

@Repository
public interface SagaNodeRepository extends JpaRepository<SagaNode, Long> {

    Optional<SagaNode> findByPathKey(String pathKey);

    /**
     * Fetches immediate children of a parent in exact insertion order (for SEQUENTIAL batches).
     */
    @Query("SELECT s FROM SagaNode s " +
           "WHERE s.pathKey LIKE CONCAT(:parentPathKey, '::%') " +
           "AND s.depth = :childDepth " +
           "ORDER BY s.sequenceOrder ASC")
    List<SagaNode> findDirectChildren(
            @Param("parentPathKey") String parentPathKey,
            @Param("childDepth") int childDepth
    );

    /**
     * Fetches all descendants of an ancestor in a specific state, ordered deepest-first
     * and reverse-sequence so leaf items compensate before their parent batches.
     */
    @Query("SELECT s FROM SagaNode s " +
           "WHERE s.pathKey LIKE CONCAT(:ancestorPathKey, '::%') " +
           "AND s.state = :state " +
           "ORDER BY s.depth DESC, s.sequenceOrder DESC")
    List<SagaNode> findDescendantsByStateBottomUp(
            @Param("ancestorPathKey") String ancestorPathKey,
            @Param("state") SagaNodeState state
    );

    /**
     * Fetches the root node and its entire descendant hierarchy.
     */
    @Query("SELECT s FROM SagaNode s " +
           "WHERE s.pathKey = :rootPathKey " +
           "OR s.pathKey LIKE CONCAT(:rootPathKey, '::%') " +
           "ORDER BY s.id ASC")
    List<SagaNode> findWorkflowTree(@Param("rootPathKey") String rootPathKey);

    /**
     * Atomic Compare-And-Swap (CAS) state transition.
     * Returns 1 if claimed, 0 if another thread already transitioned this node.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE SagaNode s SET s.state = :targetState, s.version = s.version + 1, s.updatedAt = :now " +
           "WHERE s.pathKey = :pathKey AND s.state = :expectedState")
    int transitionStateAtomically(
            @Param("pathKey") String pathKey,
            @Param("expectedState") SagaNodeState expectedState,
            @Param("targetState") SagaNodeState targetState,
            @Param("now") Instant now
    );

    /**
     * Atomic CAS state transition that also records an error message.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE SagaNode s SET s.state = :targetState, s.errorMessage = :errorMessage, " +
           "s.version = s.version + 1, s.updatedAt = :now " +
           "WHERE s.pathKey = :pathKey AND s.state = :expectedState")
    int transitionStateWithErrorAtomically(
            @Param("pathKey") String pathKey,
            @Param("expectedState") SagaNodeState expectedState,
            @Param("targetState") SagaNodeState targetState,
            @Param("errorMessage") String errorMessage,
            @Param("now") Instant now
    );

    /**
     * Increments retry_count and stores the latest failure reason during transient retries.
     */
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("UPDATE SagaNode s SET s.retryCount = s.retryCount + 1, s.errorMessage = :errorMessage, " +
           "s.version = s.version + 1, s.updatedAt = :now " +
           "WHERE s.pathKey = :pathKey")
    int recordRetryAttempt(
            @Param("pathKey") String pathKey,
            @Param("errorMessage") String errorMessage,
            @Param("now") Instant now
    );
}