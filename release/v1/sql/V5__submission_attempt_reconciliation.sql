-- Submission attempt identity and remote reconciliation.
-- Safe to re-run on MySQL; never changes task status and never retries anything by itself.
SET @db = DATABASE();

SET @sql = (SELECT IF(COUNT(*) = 0,
  'ALTER TABLE sync_task ADD COLUMN submit_attempt_id VARCHAR(64)',
  'SELECT 1') FROM information_schema.columns WHERE table_schema=@db AND table_name='sync_task' AND column_name='submit_attempt_id');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @sql = (SELECT IF(COUNT(*) = 0,
  'ALTER TABLE sync_task ADD COLUMN flink_job_reference VARCHAR(128)',
  'SELECT 1') FROM information_schema.columns WHERE table_schema=@db AND table_name='sync_task' AND column_name='flink_job_reference');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @sql = (SELECT IF(COUNT(*) = 0,
  'ALTER TABLE sync_task ADD COLUMN yarn_application_name VARCHAR(191)',
  'SELECT 1') FROM information_schema.columns WHERE table_schema=@db AND table_name='sync_task' AND column_name='yarn_application_name');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @sql = (SELECT IF(COUNT(*) = 0,
  'ALTER TABLE sync_task ADD COLUMN submit_unknown_at TIMESTAMP NULL',
  'SELECT 1') FROM information_schema.columns WHERE table_schema=@db AND table_name='sync_task' AND column_name='submit_unknown_at');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @sql = (SELECT IF(COUNT(*) = 0,
  'ALTER TABLE sync_task ADD COLUMN submit_reconciled_at TIMESTAMP NULL',
  'SELECT 1') FROM information_schema.columns WHERE table_schema=@db AND table_name='sync_task' AND column_name='submit_reconciled_at');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- One row per attempt id: a stale submission flow can never write into a newer attempt (no ABA).
SET @sql = (SELECT IF(COUNT(*) = 0,
  'ALTER TABLE sync_task ADD UNIQUE KEY uk_sync_task_submit_attempt (submit_attempt_id)',
  'SELECT 1') FROM information_schema.statistics WHERE table_schema=@db AND table_name='sync_task' AND index_name='uk_sync_task_submit_attempt');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;
