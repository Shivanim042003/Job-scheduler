package com.jobscheduler.api;

import com.jobscheduler.domain.JobStatus;
import com.jobscheduler.service.JobService;
import jakarta.validation.Valid;
import java.net.URI;
import java.util.List;
import java.util.UUID;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/jobs")
@Profile("api")
public class JobController {

    private final JobService jobService;

    public JobController(JobService jobService) {
        this.jobService = jobService;
    }

    /**
     * Asynchronous submission: 202 Accepted with the job's tracking URL. If the optional {@code Idempotency-Key}
     * header matches an earlier submission, that job is returned with 200 and {@code Idempotent-Replay: true}
     * instead of creating a duplicate.
     */
    @PostMapping
    public ResponseEntity<JobResponse> submit(
            @Valid @RequestBody SubmitJobRequest request,
            @RequestHeader(name = "Idempotency-Key", required = false) String idempotencyKey) {
        var result = jobService.submit(request.type(), request.payload(), request.maxAttempts(),
                idempotencyKey, request.runAt());
        var job = result.job();
        ResponseEntity.BodyBuilder response = result.created()
                ? ResponseEntity.accepted()
                : ResponseEntity.ok().header("Idempotent-Replay", "true");
        return response
                .location(URI.create("/api/jobs/" + job.getId()))
                .body(JobResponse.from(job));
    }

    /** Requeues a DEAD job: 202 on success, 404 if unknown, 409 if the job is not DEAD. */
    @PostMapping("/{id}/retry")
    public ResponseEntity<JobResponse> retry(@PathVariable UUID id) {
        get(id);
        if (!jobService.replay(id)) {
            throw new ResponseStatusException(HttpStatus.CONFLICT, "Only DEAD jobs can be retried: " + id);
        }
        return ResponseEntity.accepted().body(get(id));
    }

    @GetMapping("/{id}")
    public JobResponse get(@PathVariable UUID id) {
        return jobService.find(id)
                .map(JobResponse::from)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND, "Job not found: " + id));
    }

    @GetMapping
    public List<JobResponse> list(@RequestParam(required = false) JobStatus status) {
        return jobService.list(status).stream().map(JobResponse::from).toList();
    }
}
