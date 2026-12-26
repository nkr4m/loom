package com.loom.saga.repository;

import com.loom.common.model.SagaNodeState;
import com.loom.saga.model.SagaNode;

import org.springframework.data.domain.Pageable;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.stereotype.Repository;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;

@Repository
public interface SagaNodeRepository extends JpaRepository<SagaNode, Long> {

       Optional<SagaNode> findByPathKey(String pathKey);

       @Query("SELECT s FROM SagaNode s " +
                     "WHERE s.pathKey LIKE CONCAT(:parentPathKey, '::%') " +
                     "AND s.depth = :childDepth " +
                     "ORDER BY s.sequenceOrder ASC")
       List<SagaNode> findDirectChildren(
                     @Param("parentPathKey") String parentPathKey,
                     @Param("childDepth") int childDepth);

       @Query("SELECT s FROM SagaNode s " +
                     "WHERE s.pathKey LIKE CONCAT(:ancestorPathKey, '::%') " +
                     "AND s.state = :state " +
                     "ORDER BY s.depth DESC, s.sequenceOrder DESC")
       List<SagaNode> findDescendantsByStateBottomUp(
                     @Param("ancestorPathKey") String ancestorPathKey,
                     @Param("state") SagaNodeState state);

       @Query("SELECT s FROM SagaNode s " +
                     "WHERE s.pathKey = :rootPathKey " +
                     "OR s.pathKey LIKE CONCAT(:rootPathKey, '::%') " +
                     "ORDER BY s.id ASC")
       List<SagaNode> findWorkflowTree(@Param("rootPathKey") String rootPathKey);

       /**
        * Fenced CAS state transition that clears any active lease (used for
        * terminal/abort transitions).
        */
       @Modifying(clearAutomatically = true, flushAutomatically = true)
       @Query("UPDATE SagaNode s SET s.state = :targetState, s.lockedBy = null, s.leaseExpiresAt = null, " +
                     "s.version = s.version + 1, s.updatedAt = :now " +
                     "WHERE s.pathKey = :pathKey AND s.state = :expectedState AND s.lockedBy = :workerId")
       int transitionStateAtomicallyFenced(
                     @Param("pathKey") String pathKey,
                     @Param("workerId") String workerId,
                     @Param("expectedState") SagaNodeState expectedState,
                     @Param("targetState") SagaNodeState targetState,
                     @Param("now") Instant now);

       /**
        * Atomic CAS transition into an active state (RUNNING or COMPENSATING) while
        * acquiring a lease.
        */
       @Modifying(clearAutomatically = true, flushAutomatically = true)
       @Query("UPDATE SagaNode s SET s.state = :targetState, s.lockedBy = :workerId, " +
                     "s.leaseExpiresAt = :leaseExpiresAt, s.version = s.version + 1, s.updatedAt = :now " +
                     "WHERE s.pathKey = :pathKey AND s.state = :expectedState")
       int claimStateWithLease(
                     @Param("pathKey") String pathKey,
                     @Param("expectedState") SagaNodeState expectedState,
                     @Param("targetState") SagaNodeState targetState,
                     @Param("workerId") String workerId,
                     @Param("leaseExpiresAt") Instant leaseExpiresAt,
                     @Param("now") Instant now);

       /**
        * Atomically steals a lease for a node stuck in an active state whose lease has
        * expired
        * (or is unset, e.g. legacy/manually seeded rows).
        */
       @Modifying(clearAutomatically = true, flushAutomatically = true)
       @Query("UPDATE SagaNode s SET s.lockedBy = :workerId, s.leaseExpiresAt = :leaseExpiresAt, " +
                     "s.version = s.version + 1, s.updatedAt = :now " +
                     "WHERE s.pathKey = :pathKey AND s.state = :expectedState " +
                     "AND (s.leaseExpiresAt IS NULL OR s.leaseExpiresAt <= :now)")
       int stealExpiredLease(
                     @Param("pathKey") String pathKey,
                     @Param("expectedState") SagaNodeState expectedState,
                     @Param("workerId") String workerId,
                     @Param("leaseExpiresAt") Instant leaseExpiresAt,
                     @Param("now") Instant now);

       /**
        * Batch-renews leases for all active nodes currently owned by this worker.
        * Intentionally skips version bump to avoid unnecessary optimistic-lock churn
        * on heartbeats.
        */
       @Modifying(clearAutomatically = true, flushAutomatically = true)
       @Query("UPDATE SagaNode s SET s.leaseExpiresAt = :leaseExpiresAt, s.updatedAt = :now " +
                     "WHERE s.pathKey IN :pathKeys AND s.lockedBy = :workerId " +
                     "AND s.state IN (com.loom.common.model.SagaNodeState.RUNNING, " +
                     "com.loom.common.model.SagaNodeState.COMPENSATING)")
       int renewLeases(
                     @Param("pathKeys") Collection<String> pathKeys,
                     @Param("workerId") String workerId,
                     @Param("leaseExpiresAt") Instant leaseExpiresAt,
                     @Param("now") Instant now);

       @Modifying(clearAutomatically = true, flushAutomatically = true)
       @Query("UPDATE SagaNode s SET s.batchMode = :batchMode, s.maxConcurrency = :maxConcurrency, " +
                     "s.version = s.version + 1, s.updatedAt = :now " +
                     "WHERE s.pathKey = :pathKey AND s.lockedBy = :workerId")
       int updateBatchPolicyFenced(
                     @Param("pathKey") String pathKey,
                     @Param("workerId") String workerId,
                     @Param("batchMode") String batchMode,
                     @Param("maxConcurrency") Integer maxConcurrency,
                     @Param("now") Instant now);

       @Modifying(clearAutomatically = true, flushAutomatically = true)
       @Query("UPDATE SagaNode s SET s.retryCount = s.retryCount + 1, " +
                     "s.version = s.version + 1, s.updatedAt = :now " +
                     "WHERE s.pathKey = :pathKey AND s.lockedBy = :workerId " +
                     "AND s.state = com.loom.common.model.SagaNodeState.RUNNING")
       int incrementRetryCountFenced(
                     @Param("pathKey") String pathKey,
                     @Param("workerId") String workerId,
                     @Param("now") Instant now);

       /**
        * Finds root nodes stuck in an active state whose lease has expired (or is
        * unset).
        */
       @Query("SELECT s.pathKey FROM SagaNode s " +
                     "WHERE s.depth = 0 " +
                     "AND s.state IN (com.loom.common.model.SagaNodeState.RUNNING, " +
                     "com.loom.common.model.SagaNodeState.COMPENSATING) " +
                     "AND (s.leaseExpiresAt IS NULL OR s.leaseExpiresAt <= :now) " +
                     "ORDER BY s.leaseExpiresAt ASC NULLS FIRST")
       List<String> findExpiredActiveRoots(@Param("now") Instant now, Pageable pageable);

       Optional<SagaNode> findByIdempotencyKey(String idempotencyKey);

       @Modifying(clearAutomatically = true, flushAutomatically = true)
       @Query("UPDATE SagaNode s SET s.state = com.loom.common.model.SagaNodeState.COMPLETED, " +
                     "s.outputJson = :outputJson, s.lockedBy = null, s.leaseExpiresAt = null, " +
                     "s.version = s.version + 1, s.updatedAt = :now " +
                     "WHERE s.pathKey = :pathKey AND s.state = com.loom.common.model.SagaNodeState.RUNNING " +
                     "AND s.lockedBy = :workerId")
       int completeNodeWithOutputFenced(
                     @Param("pathKey") String pathKey,
                     @Param("workerId") String workerId,
                     @Param("outputJson") String outputJson,
                     @Param("now") Instant now);

       @Modifying(clearAutomatically = true, flushAutomatically = true)
       @Query("UPDATE SagaNode s SET s.state = com.loom.common.model.SagaNodeState.ABORTED, " +
                     "s.lockedBy = null, s.leaseExpiresAt = null, s.version = s.version + 1, s.updatedAt = :now " +
                     "WHERE s.pathKey = :pathKey AND s.state = com.loom.common.model.SagaNodeState.PENDING")
       int abortPendingNode(
                     @Param("pathKey") String pathKey,
                     @Param("now") Instant now);
}