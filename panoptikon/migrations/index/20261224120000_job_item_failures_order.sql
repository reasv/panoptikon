-- The failure list pages newest-first over all jobs and polls while it is open.
CREATE INDEX idx_data_job_failures_occurred ON data_job_failures(occurred_at);
