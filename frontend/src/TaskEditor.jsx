import React, { useEffect, useMemo, useRef, useState } from 'react';
import { Alert, Button, Col, Form, Input, InputNumber, Modal, Row, Select, message } from 'antd';
import EditorModal from './EditorModal.jsx';
import './task-editor.css';
import { advancedPayload, incrementalFormValue } from './taskAdvanced.mjs';
import { buildTaskSql, mongoFields } from './taskSql.mjs';
import { DEFAULT_PG_SCHEMA, defaultSchema, sameSelection, schemaNames, tableLabel, tablesInSchema, taskSchema } from './tableSelection.mjs';

const flinkType = type => ({INT4:'INT',INT8:'BIGINT',INT2:'SMALLINT',TEXT:'STRING',VARCHAR:'STRING',CHAR:'STRING',BOOL:'BOOLEAN',FLOAT8:'DOUBLE',FLOAT4:'FLOAT',DATETIME:'TIMESTAMP(3)'})[String(type).toUpperCase()] || type;

export default function TaskEditor({ open, editing, sources, icebergConnections, api, onClose, onSaved }) {
  const [form] = Form.useForm();
  const [tables,setTables] = useState([]);
  const customTarget = useRef(false);
  const [busy,setBusy] = useState(false);
  const id = Form.useWatch('sourceId',form);
  const lake = Form.useWatch('icebergConfigId',form);
  const pgSchema = Form.useWatch('pgSchema',form);
  const source = sources.find(s=>s.id===id);
  const mongo = source?.type==='MONGODB';
  const pg = source?.type==='POSTGRESQL';
  const schemas = useMemo(()=>pg?schemaNames(tables,pgSchema):[],[pg,tables,pgSchema]);
  const visibleTables = pg?tablesInSchema(tables,pgSchema):tables;
  useEffect(()=>{
    if (!open) return;
    form.resetFields();
    const t=editing;
    customTarget.current=Boolean(t?.target_table && t.target_table !== t.source_table);
    form.setFieldsValue({name:t?.name, sourceId:t?.source_id, sourceTable:t?.source_table, pgSchema:taskSchema(t), icebergConfigId:t?.iceberg_config_id ?? undefined, targetDatabase:t?.target_database,targetTable:t?.target_table,sqlScript:t?.sql_script,checkpointIntervalMs:t ? t.checkpoint_interval_ms : 30000,parallelism:t?.parallelism ?? 1,jobmanagerMemoryMb:t?.jobmanager_memory_mb ?? null,taskmanagerMemoryMb:t?.taskmanager_memory_mb ?? null,stateBackend:t?.state_backend ?? undefined,checkpointIncremental:incrementalFormValue(t?.checkpoint_incremental),checkpointTimeoutMs:t?.checkpoint_timeout_ms ?? null,checkpointMinPauseMs:t?.checkpoint_min_pause_ms ?? null,checkpointTolerableFailures:t?.checkpoint_tolerable_failures ?? null,primaryKeys:t?.primary_keys || ''});
  },[open,editing,form]);
  useEffect(()=>{
    let active=true; setTables([]);
    if(open && id) api(`/data-sources/${id}/tables`).then(rows=>{
      if(!active) return;
      setTables(rows);
      if(pg) form.setFieldsValue({pgSchema:defaultSchema(schemaNames(rows,form.getFieldValue('pgSchema')),form.getFieldValue('pgSchema'))});
    }).catch(e=>{if(active)message.error(e.message);});
    return ()=>{active=false;};
  },[open,id,api,pg,form]);
  async function generate() {
    if (!source) return;
    const table=form.getFieldValue('sourceTable');
    if(!table) return message.warning('请先选择源表');
    const schemaName=pg?(form.getFieldValue('pgSchema')||DEFAULT_PG_SCHEMA):null;
    const request={sourceId:id,table,schema:schemaName};
    setBusy(true);
    try {
      const schema=mongo ? {fields:mongoFields(),primaryKeys:['_id']} : await api(`/data-sources/${id}/tables/${encodeURIComponent(table)}/schema${schemaName ? '?schema=' + encodeURIComponent(schemaName) : ''}`);
      const current={sourceId:form.getFieldValue('sourceId'),table:form.getFieldValue('sourceTable'),schema:pg?(form.getFieldValue('pgSchema')||DEFAULT_PG_SCHEMA):null};
      if(!sameSelection(request,current)) return;
      const sql=buildTaskSql({sourceType:source.type,mode:lake?'iceberg':'print',authenticated:!mongo || Boolean(source.username),fields:schema.fields.map(f=>({name:f.name,type:flinkType(f.type)})),primaryKeys:schema.primaryKeys,pgSlot:pg?(form.getFieldValue('sqlScript')?.match(/'slot.name'\s*=\s*'([a-z0-9_]+)'/i)?.[1] || `cdc_${crypto.randomUUID().replaceAll('-','')}`):undefined,pgSchema:pg?schemaName:undefined,startupMode:pg?undefined:(editing?.startup_mode||'initial'),mysqlServerId:source.type==='MYSQL'?(editing?.mysql_server_id||undefined):undefined});
      const apply=()=>form.setFieldsValue({sqlScript:sql,primaryKeys:schema.primaryKeys.join(',')});
      if(form.getFieldValue('sqlScript')?.trim()) Modal.confirm({title:'替换现有任务 SQL？',content:<pre style={{maxHeight:320,overflow:'auto'}}>{sql}</pre>,onOk:apply,okText:'替换',cancelText:'保留原 SQL'}); else apply();
    } catch(e) { message.error(`无法生成任务 SQL 模板：${e.message}。也可以直接填写 SQL。`); }
    finally { setBusy(false); }
  }
  async function save() {
    try {
      const v=await form.validateFields();
      await api(editing?`/sync-tasks/${editing.id}`:'/sync-tasks',{method:editing?'PUT':'POST',body:JSON.stringify({...advancedPayload(v),sourceSchema:pg?(v.pgSchema||DEFAULT_PG_SCHEMA):null,sourceDatabase:source?.database_name,icebergConfigId:lake??null,targetDatabase:lake?v.targetDatabase:'',targetTable:lake?v.targetTable:'',primaryKeys:v.primaryKeys||'',startupMode:editing?.startup_mode||'initial',mysqlServerId:editing?.mysql_server_id||0})});
      message.success('任务已保存');onSaved();
    } catch(e) {if(!e.errorFields)message.error(e.message);}
  }
  return <EditorModal className="task-editor" open={open} title={<div className="task-editor-heading"><span>CDC / 同步任务</span><strong>{editing?'编辑同步任务':'新建同步任务'}</strong></div>} width={740} onCancel={onClose} onOk={save} okText="保存任务" cancelText="取消" forceRender>
    <Form form={form} layout="vertical"><Form.Item name="primaryKeys" hidden><Input/></Form.Item>
      <Form.Item name="name" label="任务名称" rules={[{required:true}]}><Input placeholder="例如：订单同步入湖"/></Form.Item>
      <div className="task-editor-group"><Row gutter={12}><Col span={pg?8:12}><Form.Item name="sourceId" label="数据源" rules={[{required:true}]}><Select options={sources.map(s=>({value:s.id,label:`${s.name} · ${s.database_name}`}))} onChange={()=>form.setFieldsValue({sourceTable:undefined,primaryKeys:'',pgSchema:undefined})}/></Form.Item></Col>
      {pg && <Col span={4}><Form.Item name="pgSchema" label="Schema" rules={[{required:true}]}><Select showSearch options={schemas.map(name=>({value:name,label:name}))} onChange={()=>form.setFieldsValue({sourceTable:undefined,primaryKeys:''})}/></Form.Item></Col>}
      <Col span={12}><Form.Item name="sourceTable" label={mongo?'源集合':'源表'} rules={[{required:true}]}><Select showSearch disabled={pg&&!pgSchema} options={visibleTables.map(t=>({value:t.name,label:tableLabel(t)}))} onChange={v=>{ form.setFieldsValue({primaryKeys:mongo?'_id':''}); if(!customTarget.current) form.setFieldValue('targetTable',v); }}/></Form.Item></Col></Row>
      <Form.Item name="icebergConfigId" label="Iceberg 数据湖（可选）"><Select allowClear placeholder="不绑定，按任务 SQL 执行" options={icebergConnections.map(c=>({value:c.id,label:c.name}))} onChange={v=>form.setFieldValue('targetDatabase',icebergConnections.find(c=>c.id===v)?.default_database)}/></Form.Item>
      {lake && <Row gutter={12}><Col span={12}><Form.Item name="targetDatabase" label="目标数据库" rules={[{required:true}]}><Input/></Form.Item></Col><Col span={12}><Form.Item name="targetTable" label="目标表" rules={[{required:true}]}><Input placeholder="默认与源表同名" onChange={e=>{customTarget.current=Boolean(e.target.value.trim());}}/></Form.Item></Col></Row>}</div>
      <div className="task-editor-toolbar"><label htmlFor="task-sql-input">任务 SQL</label><Button size="small" disabled={!source} loading={busy} onClick={generate}>生成完整 SQL 模板{source && (lake?'（Iceberg）':'（Print）')}</Button></div>
      <Form.Item name="sqlScript" rules={[{required:true}]} extra={mongo?'MongoDB 模板仅包含 _id。其他字段请在源表、目标表和 SELECT 中补充。':undefined}><Input.TextArea id="task-sql-input" spellCheck={false} placeholder="输入 Flink SQL，或生成完整模板后编辑" autoSize={{minRows:7,maxRows:16}}/></Form.Item>
      <details className="task-advanced" style={{marginTop:16}}><summary>高级配置</summary>
      <div className="selected-source"><strong>资源配置（YARN Application）</strong><br/><small>进程总内存，不是 JVM 堆大小。留空继承 application.yml 默认值；TaskManager 内存为每个进程的大小。保存后下次启动生效，Session 模式不生效。</small></div>
      <Row gutter={12}>
        <Col xs={24} sm={8}><Form.Item name="jobmanagerMemoryMb" label="JobManager 总内存（MiB）"><InputNumber min={1024} max={1048576} precision={0} step={256} placeholder="留空继承平台默认" style={{width:'100%'}} /></Form.Item></Col>
        <Col xs={24} sm={8}><Form.Item name="taskmanagerMemoryMb" label="TaskManager 总内存（MiB）"><InputNumber min={1024} max={1048576} precision={0} step={256} placeholder="留空继承平台默认" style={{width:'100%'}} /></Form.Item></Col>
        <Col xs={24} sm={8}><Form.Item name="parallelism" label="并行度"><InputNumber min={1} max={64}/></Form.Item></Col>
      </Row>
      <h4>状态后端与 Checkpoint</h4>
      <Alert type="warning" showIcon message="修改后下次启动生效；切换状态后端不能直接沿用旧 Checkpoint，需要验证 canonical Savepoint 或确认重放后重新启动。SQL 内的 SET 可能覆盖页面配置。" />
      <Row gutter={12}>
        <Col xs={24} sm={8}><Form.Item name="checkpointIntervalMs" label="触发间隔（毫秒）" extra="填 0 或留空关闭 Checkpoint"><InputNumber min={0} precision={0} placeholder="关闭"/></Form.Item></Col>
        <Col xs={24} sm={8}><Form.Item name="stateBackend" label="状态后端"><Select allowClear placeholder="继承平台 / Flink 默认" options={[{value:'hashmap',label:'HashMap（堆内状态）'},{value:'rocksdb',label:'RocksDB（本地磁盘状态）'}]} /></Form.Item></Col>
        <Col xs={24} sm={8}><Form.Item name="checkpointIncremental" label="增量 Checkpoint" tooltip="仅 RocksDB 支持；首次快照仍可能较大。"><Select allowClear placeholder="继承默认值" options={[{value:'true',label:'开启'},{value:'false',label:'关闭'}]} /></Form.Item></Col>
        <Col xs={24} sm={8}><Form.Item name="checkpointTimeoutMs" label="超时（毫秒）"><InputNumber min={1000} max={86400000} precision={0} placeholder="继承默认值" /></Form.Item></Col>
        <Col xs={24} sm={8}><Form.Item name="checkpointMinPauseMs" label="最小间隔（毫秒）"><InputNumber min={0} max={86400000} precision={0} placeholder="继承默认值" /></Form.Item></Col>
        <Col xs={24} sm={8}><Form.Item name="checkpointTolerableFailures" label="允许连续失败次数"><InputNumber min={0} max={1000} precision={0} placeholder="继承默认值" /></Form.Item></Col>
      </Row>
      </details>
    </Form></EditorModal>;
}
