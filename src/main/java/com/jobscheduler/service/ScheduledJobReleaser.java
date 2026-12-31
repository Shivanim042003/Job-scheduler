package com.jobscheduler.service;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.context.annotation.Profile;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Periodically queues scheduled jobs that are due. See {@link JobService#releaseDue}. */
@Component
@Profile("api")
public class ScheduledJobReleaser {

    private static final Logger log = LoggerFactory.getLogger(ScheduledJobReleaser.class);
    private static final int BATCH_SIZE = 200;

    private final JobService jobService;

    public ScheduledJobReleaser(JobService jobService) {
        this.jobService = jobService;
    }

    @Scheduled(fixedDelayString = "${scheduler.release.interval-millis:1000}")
    public void release() {
        try {
            int released;
            do {
                released = jobService.releaseDue(BATCH_SIZE);
            } while (released == BATCH_SIZE);
        } catch (Exception e) {
            log.warn("Releasing scheduled jobs failed; will retry: {}", e.toString());
        }
    }
}
