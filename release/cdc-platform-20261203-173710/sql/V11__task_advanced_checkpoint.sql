-- Apply once to existing databases before deploying the updated backend.
ALTER TABLE sync_task
  ADD COLUMN state_backend VARCHAR(16) NULL,
  ADD COLUMN checkpoint_incremental BOOLEAN NULL,
  ADD COLUMN checkpoint_timeout_ms INT NULL,
  ADD COLUMN checkpoint_min_pause_ms INT NULL,
  ADD COLUMN checkpoint_tolerable_failures INT NULL,
  ADD COLUMN backend_change_pending BOOLEAN NOT NULL DEFAULT FALSE;
