-- Persist the PostgreSQL schema a task reads so reopening the task editor no longer falls back to public.
SET @db = DATABASE();
SET @sql = (SELECT IF(COUNT(*) = 0,
  "ALTER TABLE sync_task ADD COLUMN source_schema VARCHAR(64) NULL DEFAULT 'public'",
  'SELECT 1') FROM information_schema.columns WHERE table_schema=@db AND table_name='sync_task' AND column_name='source_schema');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;
