import test from 'node:test';
import assert from 'node:assert/strict';
import { incrementalFormValue, advancedPayload } from './taskAdvanced.mjs';

test('boolean and MySQL numeric values round trip through Select', () => {
  for (const raw of [true, 1, '1', 'true']) {
    assert.equal(incrementalFormValue(raw), 'true');
    assert.equal(advancedPayload({checkpointIncremental: incrementalFormValue(raw)}).checkpointIncremental, true);
  }
  for (const raw of [false, 0, '0', 'false']) {
    assert.equal(incrementalFormValue(raw), 'false');
    assert.equal(advancedPayload({checkpointIncremental: incrementalFormValue(raw)}).checkpointIncremental, false);
  }
});
test('checkpoint interval submits zero when disabled and preserves positive intervals', () => {
  for (const value of [undefined, null, '', 0, 1, 30000]) {
    const payload = advancedPayload({checkpointIntervalMs: value});
    assert.equal(payload.checkpointIntervalMs, typeof value === 'number' ? value : 0);
  }
});
test('cleared fields explicitly submit null and numeric zero survives', () => {
  const result = advancedPayload({checkpointMinPauseMs: 0, checkpointTolerableFailures: 0});
  assert.equal(result.stateBackend, null);
  assert.equal(result.checkpointIncremental, null);
  assert.equal(result.checkpointTimeoutMs, null);
  assert.equal(result.checkpointMinPauseMs, 0);
  assert.equal(result.checkpointTolerableFailures, 0);
});
