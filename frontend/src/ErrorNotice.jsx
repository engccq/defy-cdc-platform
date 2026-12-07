import React from 'react';
import { Alert } from 'antd';
import { errorSummary } from './errorText.mjs';
import './error-notice.css';

export default function ErrorNotice({ title, value }) {
  const summary = errorSummary(value);
  return <Alert className="error-notice" type="error" showIcon message={title ? `${title}：${summary}` : summary}
    description={value && summary !== value ? <details><summary>查看完整错误</summary><pre>{value}</pre></details> : undefined} />;
}
