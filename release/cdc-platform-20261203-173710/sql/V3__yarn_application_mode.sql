-- Add deployment metadata for optional YARN Application submission.
SET @sql = (SELECT IF(COUNT(*) = 0,
  'ALTER TABLE sync_task ADD COLUMN deployment_mode VARCHAR(32) NOT NULL DEFAULT ''session''',
  'SELECT 1') FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='sync_task' AND column_name='deployment_mode');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;
SET @sql = (SELECT IF(COUNT(*) = 0,
  'ALTER TABLE sync_task ADD COLUMN yarn_application_id VARCHAR(128)',
  'SELECT 1') FROM information_schema.columns WHERE table_schema=DATABASE() AND table_name='sync_task' AND column_name='yarn_application_id');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;
