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

@IntegrationTest
class ScheduledJobIntegrationTest {

    @Autowired JobService jobService;
    @Autowired JobRepository jobRepository;

    @Test
    void jobDoesNotStartBeforeItsTime() {
        Instant runAt = Instant.now().plusSeconds(3);

        Job job = jobService.submit("echo", Map.of(), null, null, runAt).job();

        assertThat(job.getStatus()).isEqualTo(JobStatus.SCHEDULED);
        Job done = awaitSucceeded(job);
        assertThat(done.getStartedAt()).isAfterOrEqualTo(runAt.minusMillis(1));
    }

    @Test
    void pastStartTimeRunsStraightAway() {
        Job job = jobService.submit("echo", Map.of(), null, null, Instant.now().minusSeconds(60)).job();

        assertThat(job.getStatus()).isEqualTo(JobStatus.QUEUED);
        awaitSucceeded(job);
    }

    @Test
    void earlyMessageCannotClaimAScheduledJob() {
        Job saved = jobRepository.save(new Job("echo", Map.of(), 3, null, Instant.now().plusSeconds(3600)));

        assertThat(jobService.claim(saved.getId(), false, "worker-a").outcome()).isEqualTo(ClaimResult.Outcome.SKIP);
        assertThat(jobService.claim(saved.getId(), true, "worker-a").outcome()).isEqualTo(ClaimResult.Outcome.SKIP);
    }

    private Job awaitSucceeded(Job job) {
        await().atMost(Duration.ofSeconds(30)).untilAsserted(() -> assertThat(
                jobRepository.findById(job.getId()).orElseThrow().getStatus()).isEqualTo(JobStatus.SUCCEEDED));
        return jobRepository.findById(job.getId()).orElseThrow();
    }
}
