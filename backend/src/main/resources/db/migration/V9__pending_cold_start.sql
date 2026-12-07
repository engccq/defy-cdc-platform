-- Persist the intent for this attempt; existing rows must not trigger baseline clearing.
SET @db = DATABASE();
SET @sql = (SELECT IF(COUNT(*)=0,'ALTER TABLE sync_task ADD COLUMN cold_start_pending BOOLEAN NOT NULL DEFAULT FALSE','SELECT 1') FROM information_schema.columns WHERE table_schema=@db AND table_name='sync_task' AND column_name='cold_start_pending');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;
