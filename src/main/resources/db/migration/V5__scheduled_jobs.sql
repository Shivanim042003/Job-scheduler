-- Finds scheduled jobs that are due without scanning finished ones.
CREATE INDEX idx_jobs_scheduled_due ON jobs (next_run_at) WHERE status = 'SCHEDULED';
