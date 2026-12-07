import React from 'react';
import { Descriptions, Space, Typography } from 'antd';

const groups = [
  ['基本信息', { id: '任务 ID', name: '任务名称', status: '状态', created_at: '创建时间', updated_at: '更新时间' }],
  ['数据链路', { source_id: '数据源连接', source_database: '源数据库', source_schema: '源 Schema', source_table: '源表 / 集合', primary_keys: '主键列', iceberg_config_id: 'Iceberg 连接', target_database: '目标数据库', target_table: '目标表' }],
  ['运行配置', { startup_mode: '消费启动模式', mysql_server_id: 'MySQL Server ID 起点', parallelism: '并行度', jobmanager_memory_mb: 'JobManager 内存（MB）', taskmanager_memory_mb: 'TaskManager 内存（MB）', state_backend: '状态后端', backend_change_pending: '待应用状态后端变更' }],
  ['Checkpoint', { checkpoint_interval_ms: '触发间隔', checkpoint_incremental: '增量 Checkpoint', checkpoint_timeout_ms: '超时（ms）', checkpoint_min_pause_ms: '最小间隔（ms）', checkpoint_tolerable_failures: '可容忍失败次数', checkpoint_dir: '任务 Checkpoint 目录' }],
  ['部署与提交', { deployment_mode: '部署模式', flink_job_id: 'Flink Job ID', flink_job_reference: 'Flink 提交标识', submit_attempt_id: '提交尝试 ID', submitted_at: '提交时间', submit_unknown_at: '提交状态未确认时间', submit_reconciled_at: '最近核实时间' }],
  ['状态恢复', { recovery_source: '恢复来源', recovery_path: '恢复路径', recovery_job_id: '恢复 Job ID', recovery_revision: '恢复版本', cold_start_pending: '待确认无状态启动' }],
];
const remoteFields = { flink_state: 'Flink 状态', yarn_application_id: 'YARN 应用 ID', yarn_application_name: 'YARN 应用名称', yarn_state: 'YARN 状态', yarn_final_state: 'YARN 最终状态', yarn_flink_job_id: 'YARN Flink Job ID', yarn_flink_job_state: 'YARN Flink 作业状态', yarn_flink_rest_url: 'Flink REST 地址', yarn_flink_rest_reachable: 'Flink REST 可达' };

function connection(id, choices) {
  const choice = choices.find(c => String(c.id) === String(id));
  return id == null ? '未绑定' : choice ? `${choice.name}（#${id}）` : `#${id}`;
}

export default function TaskDetails({ task, sources, icebergConnections }) {
  function value(key) {
    const v = task[key];
    if (key === 'source_id') return connection(v, sources);
    if (key === 'iceberg_config_id') return connection(v, icebergConnections);
    if (key === 'checkpoint_interval_ms') return Number(v) > 0 ? `${v} ms（Exactly-once）` : '已关闭';
    if (v == null || v === '') return '—';
    if (['checkpoint_incremental', 'backend_change_pending', 'cold_start_pending', 'yarn_flink_rest_reachable'].includes(key)) return (v === true || v === 1 || v === 'true') ? '是' : '否';
    if (key === 'checkpoint_dir' || key === 'recovery_path') return <Typography.Text copyable>{v}</Typography.Text>;
    return String(v);
  }
  const sections = [...groups, ['集群状态', remoteFields]];
  return <Space direction="vertical" size="middle" style={{ width: '100%', overflowWrap: 'anywhere' }}>
    {sections.map(([title, fields]) => <Descriptions key={title} title={title} bordered size="small" column={{ xs: 1, sm: 2 }}>
      {Object.entries(fields).map(([key, label]) => <Descriptions.Item key={key} label={label}>{value(key)}</Descriptions.Item>)}
    </Descriptions>)}
    <section><Typography.Title level={5}>Flink SQL 任务脚本</Typography.Title>
      <pre style={{ whiteSpace: 'pre-wrap', margin: 0 }}>{task.sql_script || '—'}</pre>
    </section>
  </Space>;
}
