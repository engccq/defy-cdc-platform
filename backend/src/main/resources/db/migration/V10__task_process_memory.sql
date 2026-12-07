-- Existing installations: apply once before deploying the updated backend.
-- NULL preserves the application.yml defaults. Values are process memory in MiB.
ALTER TABLE sync_task
  ADD COLUMN jobmanager_memory_mb INT NULL,
  ADD COLUMN taskmanager_memory_mb INT NULL;
