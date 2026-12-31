package com.jobscheduler.domain;

import java.time.Instant;
import java.util.Collection;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.Modifying;
import org.springframework.data.jpa.repository.Query;
import org.springframework.data.repository.query.Param;
import org.springframework.transaction.annotation.Transactional;

/**
 * State transitions are conditional UPDATEs ("compare-and-set" on status), so two workers racing on the
 * same job can never both win, and a stale worker can never overwrite a terminal state.
 */
public interface JobRepository extends JpaRepository<Job, UUID> {

    List<Job> findTop100ByOrderByCreatedAtDesc();

    List<Job> findTop100ByStatusOrderByCreatedAtDesc(JobStatus status);

    List<Job> findTop100ByStatusAndUpdatedAtBefore(JobStatus status, Instant cutoff);

    /** Retries whose scheduled time passed long ago, so their delayed message is presumed lost. */
    List<Job> findTop100ByStatusAndNextRunAtBeforeAndUpdatedAtBefore(JobStatus status, Instant due, Instant updated);

    long countByStatus(JobStatus status);

    Optional<Job> findByIdempotencyKey(String idempotencyKey);

    List<Job> findTop100ByStatusAndLeaseExpiresAtBefore(JobStatus status, Instant cutoff);

    /** Heartbeat: extends the lease, but only for the exact worker and attempt that currently owns the job. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update Job j
               set j.leaseExpiresAt = case when j.leaseExpiresAt > :until then j.leaseExpiresAt else :until end
             where j.id = :id and j.status = :status and j.workerId = :worker and j.attempts = :attempt
            """)
    int renewLease(@Param("id") UUID id, @Param("status") JobStatus status, @Param("worker") String worker,
                   @Param("attempt") int attempt, @Param("until") Instant until);

    /**
     * Reaper: takes back a RUNNING job whose owner stopped renewing. Clearing workerId and changing the status means
     * the old owner's late result is rejected by the fenced result writes.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update Job j
               set j.status = :to, j.lastError = :error, j.updatedAt = :now, j.workerId = null,
                   j.leaseExpiresAt = null
             where j.id = :id and j.status = :from and j.attempts = :attempt and j.leaseExpiresAt < :now
            """)
    int requeueExpired(@Param("id") UUID id, @Param("from") JobStatus from, @Param("to") JobStatus to,
                       @Param("error") String error, @Param("now") Instant now, @Param("attempt") int attempt);

    /** Reaper, retries exhausted: the job is dead. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update Job j
               set j.status = :to, j.lastError = :error, j.finishedAt = :now, j.updatedAt = :now,
                   j.workerId = null, j.leaseExpiresAt = null
             where j.id = :id and j.status = :from and j.attempts = :attempt and j.leaseExpiresAt < :now
            """)
    int killExpired(@Param("id") UUID id, @Param("from") JobStatus from, @Param("to") JobStatus to,
                    @Param("error") String error, @Param("now") Instant now, @Param("attempt") int attempt);

    /**
     * Atomically moves a job into RUNNING and counts the attempt. This is a compare-and-set on the attempt counter
     * the caller observed: if another worker claimed the job after the caller read it, the counter has moved on and
     * this returns 0, so two workers acting on the same stale view can never both win.
     */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update Job j
               set j.status = :to, j.attempts = j.attempts + 1, j.startedAt = :now,
                   j.updatedAt = :now, j.workerId = :worker, j.nextRunAt = null,
                   j.leaseExpiresAt = :leaseUntil
             where j.id = :id and j.status in :from and j.attempts = :expectedAttempts
               and j.attempts < j.maxAttempts
            """)
    int claim(@Param("id") UUID id, @Param("from") Collection<JobStatus> from, @Param("to") JobStatus to,
              @Param("now") Instant now, @Param("worker") String worker,
              @Param("expectedAttempts") int expectedAttempts, @Param("leaseUntil") Instant leaseUntil);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update Job j
               set j.status = :to, j.finishedAt = :now, j.updatedAt = :now, j.lastError = null
             where j.id = :id and j.status = :from and j.workerId = :worker and j.attempts = :attempt
            """)
    int markSucceeded(@Param("id") UUID id, @Param("from") JobStatus from, @Param("to") JobStatus to,
                      @Param("now") Instant now, @Param("worker") String worker, @Param("attempt") int attempt);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update Job j
               set j.status = :to, j.lastError = :error, j.nextRunAt = :nextRunAt, j.updatedAt = :now
             where j.id = :id and j.status = :from and j.workerId = :worker and j.attempts = :attempt
            """)
    int markRetrying(@Param("id") UUID id, @Param("from") JobStatus from, @Param("to") JobStatus to,
                     @Param("error") String error, @Param("nextRunAt") Instant nextRunAt,
                     @Param("now") Instant now, @Param("worker") String worker, @Param("attempt") int attempt);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update Job j
               set j.status = :to, j.lastError = :error, j.finishedAt = :now, j.updatedAt = :now
             where j.id = :id and j.status in :from
            """)
    int markDead(@Param("id") UUID id, @Param("from") Collection<JobStatus> from, @Param("to") JobStatus to,
                 @Param("error") String error, @Param("now") Instant now);

    /** Fenced variant used when a worker reports its own attempt as dead: only the current owner may do so. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update Job j
               set j.status = :to, j.lastError = :error, j.finishedAt = :now, j.updatedAt = :now
             where j.id = :id and j.status = :from and j.workerId = :worker and j.attempts = :attempt
            """)
    int markDeadOwned(@Param("id") UUID id, @Param("from") JobStatus from, @Param("to") JobStatus to,
                      @Param("error") String error, @Param("now") Instant now,
                      @Param("worker") String worker, @Param("attempt") int attempt);

    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("update Job j set j.updatedAt = :now where j.id = :id and j.status = :status")
    int touch(@Param("id") UUID id, @Param("status") JobStatus status, @Param("now") Instant now);

    /** Puts a DEAD job back in the queue with a fresh set of attempts. */
    @Transactional
    @Modifying(clearAutomatically = true, flushAutomatically = true)
    @Query("""
            update Job j
               set j.status = :to, j.attempts = 0, j.workerId = null, j.lastError = null, j.startedAt = null,
                   j.finishedAt = null, j.nextRunAt = null, j.leaseExpiresAt = null, j.updatedAt = :now
             where j.id = :id and j.status = :from
            """)
    int replay(@Param("id") UUID id, @Param("from") JobStatus from, @Param("to") JobStatus to,
               @Param("now") Instant now);
}
