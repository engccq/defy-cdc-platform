import React, { useEffect, useMemo, useState } from 'react';
import TaskEditor from './TaskEditor.jsx';
import EditorModal from './EditorModal.jsx';
import ErrorNotice from './ErrorNotice.jsx';
import { errorSummary } from './errorText.mjs';
import TaskDetails from './TaskDetails.jsx';
import { buildTaskSql } from './taskSql.mjs';
import { createRoot } from 'react-dom/client';
import {
  App as AntApp, Button, Card, Col, Descriptions, Empty, Form, Input,
  InputNumber, Layout, Menu, Modal, Row, Select, Space, Statistic, Table,
  Tag, Typography, Switch, Drawer, Alert, Dropdown, message, theme
} from 'antd';
import {
  ApiOutlined, DatabaseOutlined, DashboardOutlined, PlayCircleOutlined,
  PlusOutlined, ReloadOutlined, SettingOutlined, StopOutlined
} from '@ant-design/icons';
import 'antd/dist/reset.css';
import './style.css';

const { Header, Sider, Content } = Layout;
const { Title, Text } = Typography;

const icebergSqlFragment = `-- 示例片段：先定义 source_table，再按业务字段替换 id。
CREATE DATABASE IF NOT EXISTS lake.\${TARGET_DATABASE};
CREATE TABLE IF NOT EXISTS lake.\${TARGET_DATABASE}.\${TARGET_TABLE} (id BIGINT NOT NULL, PRIMARY KEY (id) NOT ENFORCED)
WITH ('format-version'='2', 'write.upsert.enabled'='true');
INSERT INTO lake.\${TARGET_DATABASE}.\${TARGET_TABLE} SELECT id FROM source_table;`;

const mongoSqlTemplate = authenticated => `CREATE TEMPORARY TABLE source_table (
  _id STRING,
  PRIMARY KEY (_id) NOT ENFORCED
) WITH (
  'connector' = 'mongodb-cdc',
  'hosts' = '\${SOURCE_HOST}:\${SOURCE_PORT}',
  'database' = '\${SOURCE_DATABASE}',
  'collection' = '\${SOURCE_TABLE}',${authenticated ? "\n  'username' = '${SOURCE_USER}',\n  'password' = '${SOURCE_PASSWORD}'," : ''}
  'connection.options' = 'authSource=admin',
  'scan.startup.mode' = 'initial'
);
-- 验证模板只输出主键，不会写入 Iceberg。按需替换为业务 Sink。
CREATE TEMPORARY TABLE preview_sink (_id STRING) WITH ('connector' = 'print');
INSERT INTO preview_sink SELECT _id FROM source_table;`;

message.config({ maxCount: 3 });
const api = (url, options = {}) => fetch(`/api${url}`, {
  headers: { 'Content-Type': 'application/json', ...(options.headers || {}) },
  ...options
}).then(async response => {
  const body = await response.json().catch(() => ({}));
  if (!response.ok) {
    const detail = body?.message || `请求失败：${response.status}`;
    throw Object.assign(new Error(errorSummary(detail)), { detail });
  }
  return body;
});

function PageTitle({ eyebrow, title, description, extra }) {
  return <div className="page-title">
    <div><Text className="eyebrow">{eyebrow}</Text><Title level={2}>{title}</Title><Text type="secondary">{description}</Text></div>
    {extra && <div>{extra}</div>}
  </div>;
}

function SourcePage() {
  const [data, setData] = useState([]); const [open, setOpen] = useState(false); const [editing, setEditing] = useState(null); const [loading, setLoading] = useState(false); const [form] = Form.useForm();
  const sourceType = Form.useWatch('type', form);
  const [mongoAuth, setMongoAuth] = useState(false);
  const sourcePayload = values => values.type === 'MONGODB' && !mongoAuth
    ? { ...values, username: '', password: '' } : values;
  const [testing, setTesting] = useState(false);
  const [testResult, setTestResult] = useState(null);
  const testVersion = React.useRef(0);
  const resetTest = () => { testVersion.current++; setTesting(false); setTestResult(null); };
  const testConnection = async () => {
    const version = ++testVersion.current;
    setTesting(true); setTestResult(null);
    try {
      const values = await form.validateFields(['type', 'host', 'port', 'databaseName', 'username', 'password']);
      const result = await api('/data-sources/test', { method: 'POST', body: JSON.stringify(sourcePayload(values)), signal: AbortSignal.timeout(10000) });
      if (version === testVersion.current) setTestResult(result);
    } catch (e) {
      if (version === testVersion.current && !e.errorFields) setTestResult({ success: false, message: e.name === 'TimeoutError' ? '连接超时，请检查地址和端口' : e.detail || e.message });
    } finally {
      if (version === testVersion.current) setTesting(false);
    }
  };
  const load = () => { setLoading(true); api('/data-sources').then(setData).catch(e => message.error(e.message)).finally(() => setLoading(false)); };
  useEffect(() => { load(); }, []);
  const save = () => form.validateFields().then(values => api(editing ? `/data-sources/${editing.id}` : '/data-sources', { method: editing ? 'PUT' : 'POST', body: JSON.stringify(sourcePayload(values)) })).then(() => { message.success(editing ? '数据源已更新' : '数据源创建成功'); setOpen(false); form.resetFields(); setEditing(null); load(); }).catch(e => message.error(e.message)); const editSource = r => { resetTest(); form.resetFields(); setEditing(r); setMongoAuth(r.type === 'MONGODB' && !!r.username?.trim()); form.setFieldsValue({name:r.name,type:r.type,host:r.host,port:r.port,databaseName:r.database_name,username:r.username || '',password:''}); setOpen(true); }; const deleteSource = r => Modal.confirm({title:'删除数据源',content:`确定删除“${r.name}”？关联任务也会被删除。`,okText:'删除',okButtonProps:{danger:true},cancelText:'取消',onOk:()=>api(`/data-sources/${r.id}`,{method:'DELETE'}).then(()=>{message.success('已删除');load();}).catch(e=>message.error(e.message))});
  const columns = [
    { title: '数据源', render: (_, r) => <Space><span className="source-icon"><DatabaseOutlined /></span><div><Text strong>{r.name}</Text><br /><Text type="secondary">ID: {r.id}</Text></div></Space> },
    { title: '类型', render: r => <Tag color="blue">{r.type}</Tag> },
    { title: '连接地址', render: (_, r) => <Text code>{r.host}:{r.port}</Text> },
    { title: '默认数据库', dataIndex: 'database_name', render: value => value || <Text type="secondary">未指定</Text> },
    { title: '账号', dataIndex: 'username' },
    { title: '操作', render: (_, r) => <Space><Button type="link" onClick={() => editSource(r)}>编辑</Button><Button type="link" danger onClick={() => deleteSource(r)}>删除</Button></Space> }
  ];
  return <div><PageTitle eyebrow="CONNECTIONS" title="数据源管理" description="管理 MySQL、PostgreSQL、MongoDB CDC 数据源连接。" extra={<Space><Button icon={<ReloadOutlined />} onClick={load}>刷新</Button><Button type="primary" icon={<PlusOutlined />} onClick={() => { resetTest(); setEditing(null); setMongoAuth(false); form.resetFields(); setOpen(true); }}>新建数据源</Button></Space>} />
    <Card className="content-card" bordered={false}><Table rowKey="id" loading={loading} dataSource={data} columns={columns} locale={{ emptyText: <Empty description="还没有数据源" /> }} pagination={{ pageSize: 8 }} /></Card>
    <EditorModal open={open} title={editing ? '编辑数据源' : '新建数据源'} okText="保存数据源" cancelText="取消" onOk={save} onCancel={() => { resetTest(); setOpen(false); }} forceRender>
      <Text type="secondary">保存后，创建同步任务时可以直接从下拉框选择，不需要填写内部 ID。</Text>
      <Form form={form} autoComplete="off" onValuesChange={resetTest} layout="vertical" className="modal-form"><Form.Item name="type" label="类型" initialValue="MYSQL" rules={[{ required: true }]}><Select onChange={type => { setMongoAuth(false); form.setFieldsValue({ port: type === 'POSTGRESQL' ? 5432 : type === 'MONGODB' ? 27017 : 3306, username: '', password: '' }); }} options={[{value:'MYSQL',label:'MySQL CDC'},{value:'POSTGRESQL',label:'PostgreSQL CDC'},{value:'MONGODB',label:'MongoDB CDC'}]} /></Form.Item><Form.Item name="name" label="名称" rules={[{ required: true, message: '请输入数据源名称' }]}><Input placeholder="例如：本地订单库" /></Form.Item><Row gutter={16}><Col span={16}><Form.Item name="host" label="Host" initialValue="127.0.0.1" rules={[{ required: true }]}><Input /></Form.Item></Col><Col span={8}><Form.Item name="port" label="端口" initialValue={3306} rules={[{ required: true }]}><InputNumber style={{ width: '100%' }} /></Form.Item></Col></Row><Form.Item name="databaseName" label="默认数据库" rules={[{ required: true, message: '请输入数据库名' }]}><Input placeholder="例如：业务库" /></Form.Item>
        {sourceType === 'MONGODB' && <Form.Item label="认证方式"><Select value={mongoAuth} options={[{value:false,label:'无认证'},{value:true,label:'用户名和密码'}]} onChange={enabled => { resetTest(); setMongoAuth(enabled); form.setFieldsValue({username:'',password:''}); }} /></Form.Item>}
        {open && (sourceType !== 'MONGODB' || mongoAuth) && <Row key={`${editing?.id ?? 'new'}-${sourceType}`} gutter={16}>
          <Col span={12}><Form.Item name="username" label="用户名" preserve={false} rules={[{required:true, whitespace:true, message:'请输入用户名'}]}><Input autoComplete="off" /></Form.Item></Col>
          <Col span={12}><Form.Item name="password" label="密码" preserve={false} rules={[{required:true,message:'请输入密码'}]}><Input.Password autoComplete="new-password" /></Form.Item></Col>
        </Row>}</Form><Text type="secondary">MongoDB 使用单个 Host/端口，默认端口为 27017；认证数据库固定为 admin，也支持无认证连接。</Text>
      <Space direction="vertical"><Button icon={<ApiOutlined />} loading={testing} onClick={testConnection}>测试连接</Button>
        {testResult && (testResult.success ? <Text role="status" type="success">连接成功，可使用当前配置登录数据库。</Text> : <ErrorNotice title="连接失败" value={testResult.message || '请检查连接参数'} />)}
      </Space>
    </EditorModal>
  </div>;
}

function IcebergConnectionsPage() {
  const [data, setData] = useState([]); const [open, setOpen] = useState(false); const [editing, setEditing] = useState(null); const [loading, setLoading] = useState(false); const [form] = Form.useForm();
  const load = () => { setLoading(true); api('/iceberg-connections').then(setData).catch(e => message.error(e.message)).finally(() => setLoading(false)); };
  useEffect(() => { load(); }, []);
  // 表单字段名必须和后端 IcebergConfigController 的 key 完全一致：
  // hiveMetastoreUri / kodoEndpoint / kodoAccessKey / kodoSecretKey / pathStyleAccess / useSsl
  // （早先这里用的是 endpoint/accessKey/secretKey 且没有 Hive URI，POST 会直接 400）
  const editConnection = r => { setEditing(r); form.setFieldsValue({ name: r.name, region: r.region, hiveMetastoreUri: r.hive_metastore_uri, kodoEndpoint: r.kodo_endpoint, warehouse: r.warehouse, defaultDatabase: r.default_database, pathStyleAccess: r.path_style_access !== false, useSsl: r.use_ssl === true, kodoAccessKey: undefined, kodoSecretKey: undefined }); setOpen(true); };
  const save = () => form.validateFields().then(v => api(editing ? `/iceberg-connections/${editing.id}` : '/iceberg-connections', { method: editing ? 'PUT' : 'POST', body: JSON.stringify(v) })).then(() => { message.success(editing ? 'Iceberg 连接已更新' : 'Iceberg 连接已创建'); setOpen(false); setEditing(null); form.resetFields(); load(); }).catch(e => message.error(e.message));
  const remove = r => Modal.confirm({ title: '删除 Iceberg 连接', content: `确定删除“${r.name}”？已有任务不会被修改。`, okText: '删除', okButtonProps: { danger: true }, cancelText: '取消', onOk: () => api(`/iceberg-connections/${r.id}`, { method: 'DELETE' }).then(load).catch(e => message.error(e.message)) });
  const columns = [{ title: '连接', render: (_, r) => <div><Text strong>{r.name}</Text>{r.region && <><br /><Text type="secondary">区域：{r.region}</Text></>}</div> }, { title: 'Hive Metastore', dataIndex: 'hive_metastore_uri', ellipsis: true }, { title: 'S3 Endpoint', dataIndex: 'kodo_endpoint', ellipsis: true }, { title: '默认目标库', dataIndex: 'default_database', render: v => <Tag color="blue">{v || '未指定'}</Tag> }, { title: 'Warehouse', dataIndex: 'warehouse' }, { title: '操作', render: (_, r) => <Space><Button type="link" onClick={() => editConnection(r)}>编辑</Button><Button type="link" danger onClick={() => remove(r)}>删除</Button></Space> }];
  return <div><PageTitle eyebrow="ICEBERG CONNECTIONS" title="Iceberg 连接管理" description="维护多个目标连接。密钥不会从服务端返回，编辑时留空表示保留原值。" extra={<Space><Button icon={<ReloadOutlined />} onClick={load}>刷新</Button><Button type="primary" icon={<PlusOutlined />} onClick={() => { setEditing(null); form.resetFields(); setOpen(true); }}>新建连接</Button></Space>} /><Card className="content-card" bordered={false}><Table rowKey="id" loading={loading} dataSource={data} columns={columns} locale={{ emptyText: <Empty description="还没有 Iceberg 连接" /> }} /></Card><EditorModal open={open} title={editing ? '编辑 Iceberg 连接' : '新建 Iceberg 连接'} okText="保存连接" cancelText="取消" onOk={save} onCancel={() => setOpen(false)} forceRender><Form form={form} layout="vertical" className="modal-form" initialValues={{ pathStyleAccess: true, useSsl: false }}><Row gutter={16}><Col span={12}><Form.Item name="name" label="连接名称" rules={[{ required: true }]}><Input placeholder="例如：生产湖" /></Form.Item></Col><Col span={12}><Form.Item name="region" label="Region"><Input placeholder="例如：z0" /></Form.Item></Col></Row><Form.Item name="hiveMetastoreUri" label="Hive Metastore URI" rules={[{ required: true, message: '请输入 Hive Metastore 地址' }]} extra="Flink 用 hive catalog 建表，thrift 地址必须可达"><Input placeholder="thrift://127.0.0.1:9083" /></Form.Item><Form.Item name="kodoEndpoint" label="S3 Endpoint" rules={[{ required: true, message: '请输入 S3 Endpoint' }]}><Input placeholder="https://s3.<region>.qiniucs.com" /></Form.Item><Form.Item name="warehouse" label="Warehouse" rules={[{ required: true }]}><Input placeholder="s3a://bucket/iceberg" /></Form.Item><Form.Item name="defaultDatabase" label="默认目标库" rules={[{ required: true }]}><Input placeholder="ods" /></Form.Item><Row gutter={16}><Col span={12}><Form.Item name="kodoAccessKey" label="Access Key" rules={[{ required: !editing, message: '请输入 Access Key' }]}><Input.Password placeholder={editing ? '留空保留原值' : '请输入 Access Key'} /></Form.Item></Col><Col span={12}><Form.Item name="kodoSecretKey" label="Secret Key" rules={[{ required: !editing, message: '请输入 Secret Key' }]}><Input.Password placeholder={editing ? '留空保留原值' : '请输入 Secret Key'} /></Form.Item></Col></Row><Row gutter={16}><Col span={12}><Form.Item name="pathStyleAccess" label="Path Style Access" valuePropName="checked"><Switch /></Form.Item></Col><Col span={12}><Form.Item name="useSsl" label="HTTPS" valuePropName="checked" extra="Endpoint 是 https:// 时要打开（写入 fs.s3a.connection.ssl.enabled）"><Switch /></Form.Item></Col></Row></Form></EditorModal></div>;
}

function TaskPageLegacy() {
  const [data, setData] = useState([]); const [editing, setEditing] = useState(null); const [sources, setSources] = useState([]); const [icebergConnections, setIcebergConnections] = useState([]); const [tables, setTables] = useState([]); const [schemaFields, setSchemaFields] = useState([]); const [open, setOpen] = useState(false); const [loading, setLoading] = useState(false); const [form] = Form.useForm();
  const load = () => { setLoading(true); Promise.all([api('/sync-tasks'), api('/data-sources'), api('/iceberg-connections')]).then(([tasks, ds, connections]) => { setData(tasks); setSources(ds); setIcebergConnections(connections); }).catch(e => message.error(e.message)).finally(() => setLoading(false)); };
  useEffect(() => { load(); }, []);
  const sourceTable = Form.useWatch('sourceTable', form);
  const sourceId = Form.useWatch('sourceId', form);
  const icebergConfigId = Form.useWatch('icebergConfigId', form);
  const targetDatabase = Form.useWatch('targetDatabase', form);
  const targetTable = Form.useWatch('targetTable', form);
  const writeMode = Form.useWatch('writeMode', form) || (icebergConfigId ? 'iceberg' : 'print');
  const selectedSource = useMemo(() => sources.find(s => String(s.id) === String(sourceId)), [sources, sourceId]);
  const authenticated = Boolean(selectedSource?.username);
  useEffect(() => { if (!sourceId) { setTables([]); return; } api(`/data-sources/${sourceId}/tables`).then(setTables).catch(e => message.error(`读取数据表失败：${e.message}`)); }, [sourceId]);
  const insertMongoTemplate = () => {
    if (form.getFieldValue('sqlScript')?.trim()) return message.warning('已有 SQL 内容，未覆盖；请先清空后再插入模板');
    form.setFieldsValue({ sqlScript: mongoSqlTemplate(Boolean(selectedSource?.username)) });
  };
  useEffect(() => {
    if (!open || !sourceId || !sourceTable) return;
    let active = true;
    api(`/data-sources/${sourceId}/tables/${encodeURIComponent(sourceTable)}/schema`)
      .then(v => { if (active) { setSchemaFields(selectedSource?.type === 'MONGODB' ? [] : (v.fields || []).map(f => ({ name: f.name, type: f.type || 'STRING' }))); if (!form.getFieldValue('fields')?.length && selectedSource?.type !== 'MONGODB') form.setFieldsValue({ fields: (v.fields || []).map(f => ({ name: f.name, type: f.type || 'STRING' })) }); if (!form.getFieldValue('primaryKeys')?.length) form.setFieldsValue({ primaryKeys: v.primaryKeys || [] }); } })
      .catch(e => { if (active) message.error(`读取字段失败：${e.message}`); });
    return () => { active = false; };
  }, [open, sourceId, sourceTable, form, selectedSource?.type]);
  const fields = Form.useWatch('fields', form) || schemaFields;
  const buildPart = part => { try { return buildTaskSql({ sourceType: selectedSource?.type, authenticated, fields, primaryKeys: form.getFieldValue('primaryKeys'), mode: writeMode, startupMode: form.getFieldValue('startupMode'), mysqlServerId: form.getFieldValue('mysqlServerId'), pgSlot: form.getFieldValue('pgSlot'), pgSchema: form.getFieldValue('pgSchema'), targetDatabase, targetTable, part }); } catch (e) { message.error(e.message); return ''; } };
  const insertGenerated = (part, append = false) => { const value = buildPart(part); if (!value) return; const current = form.getFieldValue('sqlScript')?.trim(); if (current && !append) return Modal.confirm({ title: '确认替换已有 SQL', content: '已有手写内容，替换后不可恢复。', okText: '替换', cancelText: '取消', onOk: () => form.setFieldsValue({ sqlScript: value }) }); if (current && append && current.includes(value)) return message.warning('检测到重复片段，未追加'); form.setFieldsValue({ sqlScript: current ? `${current}\n\n${value}` : value }); };
  const save = () => form.validateFields().then(values => api(editing ? `/sync-tasks/${editing.id}` : '/sync-tasks', { method: editing ? 'PUT' : 'POST', body: JSON.stringify({ ...values, primaryKeys: (values.primaryKeys || []).join(',') }) })).then(() => { message.success(editing ? '同步任务已更新' : '同步任务创建成功'); setOpen(false); form.resetFields(); setTables([]); setEditing(null); load(); }).catch(e => message.error(e.message)); const editTask = r => { if (['RUNNING','SUBMITTING'].includes(r.status)) return message.warning('请先停止运行中的任务再编辑'); setEditing(r); form.setFieldsValue({name:r.name,sourceId:r.source_id,sourceDatabase:r.source_database,sourceTable:r.source_table,icebergConfigId:r.iceberg_config_id ?? r.icebergConfigId ?? null,targetDatabase:r.target_database,targetTable:r.target_table,startupMode:r.startup_mode || "initial",mysqlServerId:r.mysql_server_id ?? 0,checkpointIntervalMs:r.checkpoint_interval_ms ?? 30000,parallelism:r.parallelism ?? 1,primaryKeys:String(r.primary_keys||'').split(',').filter(Boolean),sqlScript:r.sql_script || ''}); setOpen(true); }; const deleteTask = r => Modal.confirm({title:'删除同步任务',content:`确定删除“${r.name}”？`,okText:'删除',okButtonProps:{danger:true},cancelText:'取消',onOk:()=>api(`/sync-tasks/${r.id}`,{method:'DELETE'}).then(()=>{message.success('已删除');load();}).catch(e=>message.error(e.message))});
  const action = (id, type) => api(`/sync-tasks/${id}/${type}`, { method: 'POST' }).then(result => { message.success(type === 'start' ? '任务已进入异步提交队列' : '任务已停止'); load(); return result; }).catch(e => message.error(e.message));
  const columns = [
    { title: '任务', render: (_, r) => <div><Text strong>{r.name}</Text><br /><Text type="secondary">ID: {r.id}</Text></div> },
    { title: '数据链路', render: (_, r) => <div><Text>{r.source_database}.{r.source_table}</Text><br /><Text type="secondary">→ {r.target_database || 'Print'}.{r.target_table || ''}</Text></div> },
    { title: '目标连接', render: (_, r) => <Text>{icebergConnections.find(c => String(c.id) === String(r.iceberg_config_id))?.name || (r.iceberg_config_id ? `连接 #${r.iceberg_config_id}` : 'Print / 未绑定')}</Text> },
    { title: '状态', dataIndex: 'status', render: status => <Tag color={{ RUNNING: 'success', FAILED: 'error', SUBMITTING: 'processing', CANCELED: 'default' }[status] || 'default'}>{status}</Tag> },
    { title: '消费模式', dataIndex: 'startup_mode', render: mode => mode === 'latest-offset' ? '仅增量' : '全量 + 增量' },
    { title: 'Flink Job', dataIndex: 'flink_job_id', render: value => value ? <Text code>{String(value).slice(0, 12)}...</Text> : <Text type="secondary">尚未提交</Text> },
    { title: '操作', render: (_, r) => <Space><Button size="small" type="link" onClick={() => editTask(r)}>编辑</Button><Button size="small" type="link" icon={<PlayCircleOutlined />} disabled={r.status === 'RUNNING' || r.status === 'SUBMITTING'} onClick={() => action(r.id, 'start')}>启动</Button><Button size="small" type="link" danger icon={<StopOutlined />} disabled={r.status !== 'RUNNING'} onClick={() => action(r.id, 'stop')}>停止</Button><Button size="small" type="link" danger onClick={() => deleteTask(r)}>删除</Button></Space> }
  ];
  return <div><PageTitle eyebrow="PIPELINES" title="同步任务" description="使用用户自定义 Flink SQL 构建可扩展的数据处理 Pipeline。" extra={<Space><Button icon={<ReloadOutlined />} onClick={load}>刷新</Button><Button type="primary" icon={<PlusOutlined />} onClick={() => { setEditing(null); form.resetFields(); setOpen(true); }}>新建任务</Button></Space>} />
    <Row gutter={16} className="stats-row"><Col span={8}><Card bordered={false}><Statistic title="任务总数" value={data.length} prefix={<ApiOutlined />} /></Card></Col><Col span={8}><Card bordered={false}><Statistic title="运行中" value={data.filter(x => x.status === 'RUNNING').length} valueStyle={{ color: '#16a34a' }} prefix={<PlayCircleOutlined />} /></Card></Col><Col span={8}><Card bordered={false}><Statistic title="异常任务" value={data.filter(x => x.status === 'FAILED').length} valueStyle={{ color: '#dc2626' }} prefix={<SettingOutlined />} /></Card></Col></Row>
    <Card className="content-card" bordered={false}><Table rowKey="id" loading={loading} dataSource={data} columns={columns} locale={{ emptyText: <Empty description="还没有同步任务" /> }} pagination={{ pageSize: 8 }} /></Card>
    <Modal open={open} title={editing ? '编辑同步任务' : '新建同步任务'} width={680} okText={editing ? "保存修改" : "创建任务"} cancelText="取消" onOk={save} onCancel={() => { setOpen(false); setEditing(null); form.resetFields(); }} forceRender>
      <Text type="secondary">任务执行逻辑由 SQL 脚本定义；平台负责连接凭据注入、提交、状态监控和生命周期管理。</Text>
      <Form form={form} layout="vertical" className="modal-form"><Form.Item name="name" label="任务名称" rules={[{ required: true, message: '请输入任务名称' }]}><Input placeholder="例如：订单清洗与入湖" /></Form.Item><Form.Item name="sourceId" label="数据源" rules={[{ required: true, message: '请选择数据源' }]}><Select onChange={id => { setTables([]); form.setFieldsValue({sourceDatabase:sources.find(x=>x.id===id)?.database_name,sourceTable:undefined,primaryKeys:[]}); }} placeholder="请选择已配置的数据源" options={sources.map(s => ({ value: s.id, label: `${s.name}  ·  ${s.host}:${s.port}` }))} /></Form.Item>{selectedSource && <div className="selected-source"><Descriptions size="small" column={2}><Descriptions.Item label={`${selectedSource.type || '数据库'} 地址 / 端口`}>{selectedSource.host}:{selectedSource.port}</Descriptions.Item><Descriptions.Item label="默认库">{selectedSource.database_name}</Descriptions.Item></Descriptions></div>}<Row gutter={16}><Col span={12}><Form.Item name="sourceDatabase" label="源数据库" rules={[{ required: true, message: '请输入源数据库' }]}><Input readOnly placeholder="选择数据源后自动填充" /></Form.Item></Col><Col span={12}><Form.Item name="sourceTable" label={selectedSource?.type === 'MONGODB' ? '源集合' : '源表'} rules={[{ required: true, message: '请选择源表' }]}><Select showSearch onChange={() => form.setFieldsValue({primaryKeys:[]})} placeholder="选择源表" options={tables.map(t => ({ value: t.name, label: t.name }))} notFoundContent={sourceId ? '没有发现数据表' : '请先选择数据源'} /></Form.Item></Col></Row><Form.Item name="icebergConfigId" label="目标连接"><Select allowClear placeholder="Print（不绑定目标）" options={icebergConnections.map(c => ({ value: c.id, label: `${c.name} · ${c.default_database || '未指定'}` }))} onChange={id => { if (id == null) { form.setFieldsValue({ targetDatabase: undefined, targetTable: undefined }); return; } const c = icebergConnections.find(x => String(x.id) === String(id)); if (c?.default_database) form.setFieldsValue({ targetDatabase: c.default_database }); }} /></Form.Item><Row gutter={16}><Col span={12}><Form.Item name="targetDatabase" label="Iceberg 数据库"><Input placeholder="Print 可留空；绑定后可编辑" /></Form.Item></Col><Col span={12}><Form.Item name="targetTable" label="Iceberg 表名"><Input placeholder="Print 可留空；例如 orders" /></Form.Item></Col></Row><div className="selected-source"><Text strong>最终目标预览：</Text> {icebergConfigId ? `lake.${targetDatabase || '${TARGET_DATABASE}'}.${targetTable || '${TARGET_TABLE}'}` : 'Print / 不写入 Iceberg'}</div><Form.Item name="primaryKeys" label="主键列（元数据，可选）"><Select mode="tags" placeholder="可选：例如 id" /></Form.Item>
      <Form.Item name="sqlScript" label="Flink SQL 任务脚本" rules={[{ required: true, message: '请输入 SQL 脚本' }]} extra="可使用 ${SOURCE_HOST}、${SOURCE_PORT}、${SOURCE_DATABASE}、${SOURCE_TABLE}、${SOURCE_USER}、${SOURCE_PASSWORD} 等平台变量；不要在脚本中写入密码。绑定任务使用 lake.${TARGET_DATABASE}.${TARGET_TABLE}（不加引号）；旧 CREATE CATALOG 或硬编码 ods.* 需要手动改写，用户 SQL 不会自动覆盖。"><Input.TextArea autoSize={{ minRows: 12, maxRows: 24 }} placeholder="CREATE TABLE source_table (...);\n\nCREATE TABLE target_table (...);\n\nINSERT INTO target_table SELECT * FROM source_table;" /></Form.Item><Space wrap><Button onClick={() => { if (form.getFieldValue('sqlScript')?.trim()) return message.warning('已有 SQL 内容，未覆盖；请先清空后再插入片段'); form.setFieldsValue({ sqlScript: icebergSqlFragment }); }}>插入 Iceberg 目标片段（不可直接执行）</Button>{selectedSource?.type === 'MONGODB' && <Button onClick={insertMongoTemplate}>插入 MongoDB SQL 模板</Button>}</Space><Title level={5}>运行配置</Title>
      <Form.Item name="startupMode" label="消费启动模式" initialValue="initial" rules={[{required:true}]} extra="仅在未从状态恢复时生效。已有目标表不要用仅增量模式补停机期间的数据。">
        <Select options={[{value:'initial',label:'全量快照 + 增量（initial）'},{value:'latest-offset',label:'仅消费启动后的变更（latest-offset）'}]} />
      </Form.Item>
      <Row gutter={12}>
        {selectedSource?.type === 'MYSQL' && <Col span={8}><Form.Item name="mysqlServerId" label="MySQL Server ID 起点" preserve={false} initialValue={0} extra="SQL 任务实际使用源表 WITH 中的 server-id。" rules={[{required:true}]}><InputNumber min={0} max={2147483583} precision={0} style={{width:'100%'}} /></Form.Item></Col>}
        <Col span={8}><Form.Item name="checkpointIntervalMs" label="Checkpoint（毫秒）" initialValue={30000} rules={[{required:true}]}><InputNumber min={1000} max={3600000} precision={0} style={{width:'100%'}} /></Form.Item></Col>
        <Col span={8}><Form.Item name="parallelism" label="Flink 并行度" initialValue={1} extra="本地集群目前只有 1 个 Slot。" rules={[{required:true}]}><InputNumber min={1} max={64} precision={0} style={{width:'100%'}} /></Form.Item></Col>
      </Row></Form>
    </Modal>
  </div>;
}

function TaskPage() {
  const [data, setData] = useState([]); const [sources, setSources] = useState([]); const [icebergConnections, setIcebergConnections] = useState([]); const [loading, setLoading] = useState(false); const [open, setOpen] = useState(false); const [editing, setEditing] = useState(null); const [detail, setDetail] = useState(null); const [busy, setBusy] = useState({});
  const load = (silent = false) => { if (!silent) setLoading(true); Promise.all([api('/sync-tasks'), api('/data-sources'), api('/iceberg-connections')]).then(([tasks, ds, connections]) => { setData(tasks); setSources(ds); setIcebergConnections(connections); }).catch(e => { if (!silent) message.error(e.message); }).finally(() => { if (!silent) setLoading(false); }); };
  useEffect(() => { load(); const timer = setInterval(() => load(true), 10000); return () => clearInterval(timer); }, []);
  const edit = task => { if (['RUNNING', 'SUBMITTING', 'STOPPING', 'RESTARTING'].includes(task.status)) return message.warning('请先停止运行中的任务再编辑'); setEditing(task); setOpen(true); };
  const viewDetails = task => api(`/sync-tasks/${task.id}/status`).then(setDetail).catch(e => { setDetail(task); message.error(e.message); });
  const action = (id, type, payload) => { setBusy(v => ({ ...v, [id]: true })); return api(`/sync-tasks/${id}/${type}`, { method: 'POST', body: payload && JSON.stringify(payload) }).then(result => { if (type === 'reconcile' || type === 'resolve') setDetail(result); else message.success(`请求已处理：${result.status}`); }).then(() => load()).catch(e => { message.error(e.message); load(); }).finally(() => setBusy(v => ({ ...v, [id]: false }))); };
  const restore = async task => {
    try {
      const options = await api(`/sync-tasks/${task.id}/restore-options`);
      let mode = 'checkpoint', statePath = '';
      Modal.confirm({title: `从状态恢复：${task.name}`, content: <Space direction="vertical"><Text>{options.checkpointHint}</Text><Select defaultValue={mode} options={['checkpoint','savepoint'].map(value=>({value,label:value}))} onChange={v=>{mode=v;}}/><Input placeholder="已完成的状态目录 URI" onChange={e=>{statePath=e.target.value.trim();}}/></Space>, onOk: () => { if (!statePath) { message.warning('请输入完整状态目录 URI'); return Promise.reject(); } return action(task.id,'restore',{mode,statePath}); }});
    } catch(e) { message.error(e.message); }
  };
  const start = task => {
    let mode = 'auto', statePath = '', confirmed = false;
    Modal.confirm({
      title: `启动任务：${task.name}`,
      width: 600,
      okText: '启动', cancelText: '取消',
      content: <Space direction="vertical" style={{ width: '100%' }}>
        <Text>普通启动使用已保存的恢复路径。“本次忽略 Checkpoint”仅影响本次提交；未确认新作业成功启动时保留旧恢复点，确认后清除，新 Checkpoint 将重新记录。恢复失败不会自动切换无状态启动。</Text>
        {task.last_error && <ErrorNotice title="上次错误" value={task.last_error} />}
        <Select style={{ width: '100%' }} defaultValue="auto" onChange={value => { mode = value; }} options={[
          { value: 'auto', label: '启动 / 重试恢复（使用已保存路径；没有则正常启动）' },
          { value: 'checkpoint', label: '指定 Checkpoint' },
          { value: 'savepoint', label: '指定 Savepoint' },
          { value: 'cold-start', label: '本次忽略 Checkpoint 启动（不恢复状态）' }
        ]} />
        <Input placeholder="指定恢复时填写完整 chk-* / savepoint-* 目录 URI" onChange={e => { statePath = e.target.value.trim(); }} />
        <Alert type="warning" showIcon message="不恢复状态将按 SQL 的 scan.startup.mode 重新读取数据；initial 会重新做全量快照，可能重放数据或残留旧明细。平台不会清空目标表。" />
        <Space><Switch onChange={value => { confirmed = value; }} /><Text>我已确认不恢复状态的重放风险（仅重新启动时必选）</Text></Space>
      </Space>,
      onOk: () => {
        if (mode === 'auto') return action(task.id, 'start');
        if (mode === 'cold-start') {
          if (!confirmed) { message.warning('请先确认不恢复状态的重放风险'); return Promise.reject(); }
          return action(task.id, 'restore', { mode });
        }
        if (!statePath) { message.warning('请输入已完成的状态目录 URI'); return Promise.reject(); }
        return action(task.id, 'restore', { mode, statePath });
      }
    });
  };
  const remove = task => Modal.confirm({ title: '删除同步任务', content: `确定删除“${task.name}”？此操作不会删除 Iceberg 数据。`, okText: '删除', okButtonProps: { danger: true }, cancelText: '取消', onOk: () => api(`/sync-tasks/${task.id}`, { method: 'DELETE' }).then(load).catch(e => message.error(e.message)) });
  const color = { RUNNING: 'success', FAILED: 'error', SUBMITTING: 'processing', RESTARTING: 'processing', LOST: 'error', CANCELED: 'default', FINISHED: 'blue' };
  const columns = [
    { title: 'ID', dataIndex: 'id', width: 70, ellipsis: true },
    { title: '任务', ellipsis: true, render: (_, r) => <Typography.Link href="#" title={r.name} onClick={e => { e.preventDefault(); viewDetails(r); }}>{r.name}</Typography.Link> },
    { title: '数据源连接', ellipsis: true, render: (_, r) => sources.find(s => String(s.id) === String(r.source_id))?.name || `数据源 #${r.source_id}` },
    { title: '数据源表', ellipsis: true, render: (_, r) => [r.source_database, r.source_schema, r.source_table].filter(Boolean).join('.') || '—' },
    { title: '目标数据湖', ellipsis: true, render: (_, r) => r.iceberg_config_id == null ? '未绑定' : [r.target_database, r.target_table].filter(Boolean).join('.') || '—' },
    { title: '状态', dataIndex: 'status', render: status => <Tag color={color[status] || 'default'}>{status}</Tag> },
    { title: '操作', render: (_, r) => {
      const running = ['RUNNING', 'RESTARTING'].includes(r.status);
      const transitioning = ['SUBMITTING', 'STOPPING'].includes(r.status);
      const unknown = r.status === 'UNKNOWN';
      const locked = running || transitioning || unknown || busy[r.id];
      return <Space size="small">
        <Button size="small" danger={running} disabled={transitioning} loading={busy[r.id]} onClick={() => unknown ? action(r.id, 'reconcile') : running ? action(r.id, 'stop') : start(r)}>
          {({ UNKNOWN: '核实远端状态', SUBMITTING: '启动中', STOPPING: '停止中', FAILED: '重试', LOST: '重试' })[r.status] || (running ? '停止' : '启动')}
        </Button>
        <Dropdown trigger={['click']} disabled={!!locked} menu={{ items: [{ key: 'restore', label: '从状态恢复' }, { key: 'edit', label: '编辑' }, { key: 'delete', label: '删除', danger: true }], onClick: ({ key }) => key === 'restore' ? restore(r) : key === 'edit' ? edit(r) : remove(r) }}><Button type="text" size="small">更多</Button></Dropdown>
      </Space>;
    } }
  ];
  return <div><PageTitle eyebrow="PIPELINES" title="同步任务" description="任务状态每 10 秒自动刷新；Checkpoint 路径由平台环境配置。" extra={<Space><Button icon={<ReloadOutlined />} onClick={() => load()}>刷新</Button><Button type="primary" icon={<PlusOutlined />} onClick={() => { setEditing(null); setOpen(true); }}>新建任务</Button></Space>} /><Row gutter={16} className="stats-row"><Col span={8}><Card bordered={false}><Statistic title="任务总数" value={data.length} /></Card></Col><Col span={8}><Card bordered={false}><Statistic title="运行中" value={data.filter(x => ['RUNNING','RESTARTING'].includes(x.status)).length} valueStyle={{ color: '#16a34a' }} /></Card></Col><Col span={8}><Card bordered={false}><Statistic title="异常任务" value={data.filter(x => ['FAILED','LOST'].includes(x.status)).length} valueStyle={{ color: '#dc2626' }} /></Card></Col></Row><Card className="content-card" bordered={false}><Table rowKey="id" scroll={{ x: 960 }} loading={loading} dataSource={data} columns={columns} locale={{ emptyText: <Empty description="还没有同步任务" /> }} pagination={{ pageSize: 8 }} /></Card><TaskEditor open={open} editing={editing} sources={sources} icebergConnections={icebergConnections} api={api} onClose={() => { setOpen(false); setEditing(null); }} onSaved={() => { setOpen(false); setEditing(null); load(); }} /><Drawer title={detail ? `任务详情 · ${detail.name}` : '任务详情'} open={Boolean(detail)} onClose={() => setDetail(null)} width="min(860px, 100vw)">{detail && <Space direction="vertical" style={{ width: '100%' }}><TaskDetails task={detail} sources={sources} icebergConnections={icebergConnections} />
      {detail.status === 'UNKNOWN' && <Alert type="warning" showIcon message="尚未确认远端是否创建作业，不会自动重试" description={<><p>请在对应 Flink / YARN 集群核对本次提交：{detail.flink_job_reference || detail.yarn_application_name || '未记录提交标识'}。</p><Button onClick={() => { let note = ''; Modal.confirm({ title:'确认远端未创建此次作业？', content:<Input.TextArea placeholder="填写人工核对依据。不要仅根据网络错误确认。" onChange={e=>{note=e.target.value.trim();}} />, okText:'记录为失败，允许重试', onOk:()=>{if(!note){message.warning('请填写核对依据');return Promise.reject();} return action(detail.id,'resolve',{resolution:'FAILED',note});} }); }}>已人工确认未创建作业</Button></>} />}
      {detail.last_error && <ErrorNotice value={detail.last_error} />}</Space>}</Drawer></div>;
}

function App() { const [page, setPage] = useState('tasks'); const { token } = theme.useToken(); return <Layout className="app-layout"><Sider breakpoint="lg" collapsedWidth="0" className="app-sider"><div className="brand"><div className="brand-mark">C</div><div><b>CDC Platform</b><small>Realtime Data Lake</small></div></div><Menu theme="dark" mode="inline" selectedKeys={[page]} onClick={e => setPage(e.key)} items={[{ key: 'tasks', icon: <DashboardOutlined />, label: '同步任务' }, { key: 'sources', icon: <DatabaseOutlined />, label: '数据源管理' }, { key: 'iceberg-connections', icon: <SettingOutlined />, label: 'Iceberg 连接' }]} /></Sider><Layout><Header className="app-header"><div><Text className="header-kicker">DATA INTEGRATION</Text><div className="header-title">Flink SQL <span>·</span> Extensible CDC Runtime</div></div><Tag color="green">Connected</Tag></Header><Content className="app-content" style={{ background: token.colorBgLayout }}>{page === 'tasks' ? <TaskPage /> : page === 'sources' ? <SourcePage /> : <IcebergConnectionsPage />}</Content></Layout></Layout>; }
createRoot(document.getElementById('root')).render(<AntApp><App /></AntApp>);
