import assert from 'node:assert/strict';
import test from 'node:test';
import { errorSummary } from './errorText.mjs';

test('短错误保留原文，空错误使用可读提示', () => {
  assert.equal(errorSummary('连接超时'), '连接超时');
  assert.equal(errorSummary('  '), '请求失败，请稍后重试。');
});

test('长行、堆栈和转义换行不撑开提示', () => {
  for (const separator of ['\n', '\r\n', '\\n']) {
    assert.equal(errorSummary(`连接失败${separator}stack`), '连接失败…');
  }
  assert.equal(errorSummary('x'.repeat(10000)), 'x'.repeat(120) + '…');
  assert.match(errorSummary('Cannot parse JobID'), /Job ID 格式/);
});
