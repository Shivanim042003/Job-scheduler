package com.jobscheduler.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

import com.jobscheduler.domain.Job;
import com.jobscheduler.domain.JobRepository;
import com.jobscheduler.domain.JobStatus;
import com.jobscheduler.support.IntegrationTest;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;

/** Jobs are saved directly (no message published) unless a test needs the live worker. */
@IntegrationTest
class RecoveryGapsIntegrationTest {

    @Autowired JobService jobService;
    @Autowired JobRepository jobRepository;
    @Autowired IdempotentEffects effects;

    @Test
    void duplicateMessageDoesNotCutABackoffShort() {
        Job saved = jobRepository.save(new Job("echo", Map.of(), 3));
        Job first = jobService.claim(saved.getId(), false, "worker-a").job();
        jobService.markRetrying(first, "boom", Instant.now().plusSeconds(60));

        ClaimResult duplicate = jobService.claim(saved.getId(), false, "worker-b");

        assertThat(duplicate.outcome()).isEqualTo(ClaimResult.Outcome.SKIP);
    }

    @Test
    void effectThatOutlastsTheLeaseKeepsOwnership() {
        Job saved = jobRepository.save(new Job("echo", Map.of(), 3));
        Job owned = jobService.claim(saved.getId(), false, "slow-worker").job();

        // The test lease is 5s and the reaper runs every 500ms.
        effects.runOnceAsOwner(owned, "slow", () -> sleep(6_000));
        sleep(1_500);

        Job after = jobRepository.findById(saved.getId()).orElseThrow();
        assertThat(after.getStatus()).isEqualTo(JobStatus.RUNNING);
        assertThat(after.getWorkerId()).isEqualTo("slow-worker");
        jobService.markSucceeded(owned);
    }

    @Test
    void deadJobCanBeReplayedOnce() {
        Job job = jobService.submit("no-such-job-type", Map.of(), null);
        awaitDead(job);

        assertThat(jobService.replay(job.getId())).isTrue();

        awaitDead(job); // it ran again and failed the same way
        Job done = jobService.submit("echo", Map.of(), null);
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(
                jobRepository.findById(done.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.SUCCEEDED));
        assertThat(jobService.replay(done.getId())).isFalse();
    }

    private void awaitDead(Job job) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(
                jobRepository.findById(job.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.DEAD));
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            throw new IllegalStateException(e);
        }
    }
}
