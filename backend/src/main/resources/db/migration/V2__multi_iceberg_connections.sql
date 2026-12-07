-- Multi-Iceberg connections. Safe to re-run on MySQL; never changes task status or SQL.
SET @db = DATABASE();

SET @sql = (SELECT IF(COUNT(*) = 0,
  'ALTER TABLE iceberg_config ADD COLUMN name VARCHAR(128) NOT NULL DEFAULT ''默认连接''',
  'SELECT 1') FROM information_schema.columns WHERE table_schema=@db AND table_name='iceberg_config' AND column_name='name');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;
SET @sql = (SELECT IF(COUNT(*) = 0,
  'ALTER TABLE iceberg_config ADD COLUMN region VARCHAR(64) NOT NULL DEFAULT ''cn-east-1''',
  'SELECT 1') FROM information_schema.columns WHERE table_schema=@db AND table_name='iceberg_config' AND column_name='region');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;
SET @sql = (SELECT IF(extra LIKE '%auto_increment%', 'SELECT 1',
  'ALTER TABLE iceberg_config MODIFY COLUMN id BIGINT NOT NULL AUTO_INCREMENT') FROM information_schema.columns
  WHERE table_schema=@db AND table_name='iceberg_config' AND column_name='id');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

-- Prepare and populate the new column before publishing it. If interrupted, rerun
-- with writers stopped. Once published, never reinterpret an intentional NULL binding.
SET @legacy = NOT EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema=@db AND table_name='sync_task' AND column_name='iceberg_config_id');
SET @sql = (SELECT IF(@legacy AND COUNT(*)=0, 'ALTER TABLE sync_task ADD COLUMN v2_pending_binding BIGINT NULL', 'SELECT 1') FROM information_schema.columns WHERE table_schema=@db AND table_name='sync_task' AND column_name='v2_pending_binding');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;
SET @sql = IF(@legacy, 'UPDATE sync_task SET v2_pending_binding=1 WHERE LOWER(sql_script) REGEXP ''create[[:space:]]+catalog[[:space:]]+lake([[:space:]]|$)''', 'SELECT 1');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;
SET @sql = IF(@legacy, 'ALTER TABLE sync_task CHANGE COLUMN v2_pending_binding iceberg_config_id BIGINT NULL', 'SELECT 1');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;

SET @sql = (SELECT IF(COUNT(*) = 0,
  'ALTER TABLE sync_task ADD CONSTRAINT fk_task_iceberg_config FOREIGN KEY (iceberg_config_id) REFERENCES iceberg_config(id)',
  'SELECT 1') FROM information_schema.table_constraints
  WHERE constraint_schema=@db AND table_name='sync_task' AND constraint_name='fk_task_iceberg_config');
PREPARE stmt FROM @sql; EXECUTE stmt; DEALLOCATE PREPARE stmt;
