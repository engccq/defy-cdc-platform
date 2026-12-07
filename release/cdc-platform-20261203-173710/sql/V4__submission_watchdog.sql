-- Track submission age so an interrupted platform process cannot leave a task stuck forever.
SET @db = DATABASE();
SET @sql = (SELECT IF(COUNT(*) = 0,
  'ALTER TABLE sync_task ADD COLUMN submitted_at TIMESTAMP NULL',
  'SELECT 1') FROM information_schema.columns WHERE table_schema=@db AND table_name='sync_task' AND column_name='submitted_at');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;
