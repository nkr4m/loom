package com.loom.outbox.repository;

import com.loom.outbox.model.OutboxEvent;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;

import java.time.Instant;
import java.util.List;

public interface OutboxEventRepository extends JpaRepository<OutboxEvent, Long> {

    @Query(value = """
            WITH candidate AS (
                SELECT id
                FROM outbox_events
                WHERE (
                    status IN ('PENDING', 'FAILED')
                    AND next_attempt_at <= :now
                ) OR (
                    status = 'IN_FLIGHT'
                    AND lease_expires_at <= :now
                )
                ORDER BY next_attempt_at ASC, id ASC
                LIMIT :batchSize
                FOR UPDATE SKIP LOCKED
            )
            UPDATE outbox_events o
            SET status = 'IN_FLIGHT',
                locked_by = :workerId,
                lease_expires_at = :leaseExpiresAt,
                version = o.version + 1,
                updated_at = :now
            FROM candidate c
            WHERE o.id = c.id
            RETURNING o.*
            """, nativeQuery = true)
    List<OutboxEvent> claimBatch(
            @Param("workerId") String workerId,
            @Param("batchSize") int batchSize,
            @Param("now") Instant now,
            @Param("leaseExpiresAt") Instant leaseExpiresAt
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE outbox_events
            SET lease_expires_at = :leaseExpiresAt,
                updated_at = :now
            WHERE id IN (:ids)
              AND status = 'IN_FLIGHT'
              AND locked_by = :workerId
            """, nativeQuery = true)
    int renewLeases(
            @Param("ids") List<Long> ids,
            @Param("workerId") String workerId,
            @Param("leaseExpiresAt") Instant leaseExpiresAt,
            @Param("now") Instant now
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE outbox_events
            SET status = 'SENT',
                sent_at = :now,
                locked_by = NULL,
                lease_expires_at = NULL,
                last_error = NULL,
                version = version + 1,
                updated_at = :now
            WHERE id = :id
              AND status = 'IN_FLIGHT'
              AND locked_by = :workerId
            """, nativeQuery = true)
    int markSentFenced(
            @Param("id") Long id,
            @Param("workerId") String workerId,
            @Param("now") Instant now
    );

    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query(value = """
            UPDATE outbox_events
            SET status = CASE WHEN attempts + 1 >= max_attempts THEN 'DEAD' ELSE 'FAILED' END,
                attempts = attempts + 1,
                next_attempt_at = :nextAttemptAt,
                last_error = :errorMessage,
                locked_by = NULL,
                lease_expires_at = NULL,
                version = version + 1,
                updated_at = :now
            WHERE id = :id
              AND status = 'IN_FLIGHT'
              AND locked_by = :workerId
            """, nativeQuery = true)
    int markFailedFenced(
            @Param("id") Long id,
            @Param("workerId") String workerId,
            @Param("errorMessage") String errorMessage,
            @Param("nextAttemptAt") Instant nextAttemptAt,
            @Param("now") Instant now
    );
}