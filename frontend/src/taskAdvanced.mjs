// Select values must be strings/numbers; database BOOLEAN may arrive as boolean or 0/1.
export function incrementalFormValue(value) {
  if (value == null || value === '') return undefined;
  if (value === true || value === 1 || value === '1' || value === 'true') return 'true';
  if (value === false || value === 0 || value === '0' || value === 'false') return 'false';
  return undefined;
}
export function advancedPayload(values) {
  return {
    ...values,
    checkpointIntervalMs: values.checkpointIntervalMs || 0,
    stateBackend: values.stateBackend || null,
    checkpointIncremental: values.checkpointIncremental == null ? null : values.checkpointIncremental === 'true',
    jobmanagerMemoryMb: values.jobmanagerMemoryMb ?? null,
    taskmanagerMemoryMb: values.taskmanagerMemoryMb ?? null,
    checkpointTimeoutMs: values.checkpointTimeoutMs ?? null,
    checkpointMinPauseMs: values.checkpointMinPauseMs ?? null,
    checkpointTolerableFailures: values.checkpointTolerableFailures ?? null,
  };
}
