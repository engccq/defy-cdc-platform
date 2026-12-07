import assert from 'node:assert/strict';
import test from 'node:test';
import { fitRect, gestureRect } from './editorModalBounds.mjs';

const view = { width: 800, height: 600 };
const rect = { x: 130, y: 90, width: 400, height: 300 };
test('drag clamps all four sides without resizing', () => {
  assert.deepEqual(gestureRect(rect, 'move', -900, -900, view), { ...rect, x: 0, y: 0 });
  assert.deepEqual(gestureRect(rect, 'move', 900, 900, view), { ...rect, x: 400, y: 300 });
});
test('resize preserves the anchored corner at minimum and maximum size', () => {
  assert.deepEqual(gestureRect(rect, 'resize', -900, -900, view), { ...rect, width: 280, height: 200 });
  assert.deepEqual(gestureRect(rect, 'resize', 900, 900, view), { ...rect, width: 670, height: 510 });
});
test('restore on a smaller viewport, even below the normal minimum', () => {
  assert.deepEqual(fitRect(rect, { width: 320, height: 480 }), { ...rect, x: 0, width: 320 });
  assert.deepEqual(fitRect(rect, { width: 240, height: 180 }), { x: 0, y: 0, width: 240, height: 180 });
  assert.deepEqual(fitRect(rect, view), rect);
});
