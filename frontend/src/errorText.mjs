export function errorSummary(value) {
  const text = String(value ?? '').trim();
  if (!text) return '请求失败，请稍后重试。';
  if (/Cannot parse JobID|Cannot resolve path parameter \(jobid\)/i.test(text)) return 'Flink 不接受本次提交的 Job ID 格式。';
  const line = text.split(/\\n|[\r\n\u2028\u2029]/, 1)[0].trim();
  return line.length > 120 || line !== text ? `${line.slice(0, 120)}…` : line;
}
