-- Preserve existing task intervals, including the former 30000 ms default.
ALTER TABLE sync_task ALTER COLUMN checkpoint_interval_ms SET DEFAULT 0;
