package io.defy.cdc.flink;

import io.defy.cdc.controller.SyncTaskController;
import io.defy.cdc.restore.RestorePlan;
import io.defy.cdc.service.SyncTaskService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.mock.env.MockEnvironment;

import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;

/** Real claim/dispatch/edit SQL, private in-memory database and no cluster access. */
class AutomaticStartTest {
    final FlinkRestClient flink = mock(FlinkRestClient.class);
    final YarnApplicationClient yarn = mock(YarnApplicationClient.class);
    final MockEnvironment env = new MockEnvironment().withProperty("flink.job-jar", "pom.xml")
            .withProperty("flink.checkpoint-dir", "file:///checkpoints");
    JdbcTemplate db;
    SyncTaskService tasks;
    SyncTaskController controller;
    final Map<String,Object> form = map("name", "job", "sourceId", 1, "sqlScript", "PRINT 'x'");
    final List<RestorePlan> runs = new ArrayList<>();

    private static String repeat(String value, int count) {
        StringBuilder result = new StringBuilder();
        for (int i = 0; i < count; i++) result.append(value);
        return result.toString();
    }

    @BeforeEach void setup() {
        db = new JdbcTemplate(new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID() + ";MODE=MySQL;DB_CLOSE_DELAY=-1"));
        db.execute("create table data_source(id bigint)");
        db.update("insert into data_source values(1)");
        db.execute("create table sync_task(id bigint auto_increment primary key,name varchar,source_id bigint,source_database varchar,source_schema varchar,source_table varchar,target_database varchar,target_table varchar,primary_keys varchar,startup_mode varchar,mysql_server_id int,checkpoint_interval_ms int,parallelism int,jobmanager_memory_mb int,taskmanager_memory_mb int,state_backend varchar,checkpoint_incremental boolean,checkpoint_timeout_ms int,checkpoint_min_pause_ms int,checkpoint_tolerable_failures int,backend_change_pending boolean default false,sql_script varchar,iceberg_config_id bigint,status varchar default 'DRAFT',deployment_mode varchar,submit_attempt_id varchar,flink_job_reference varchar,yarn_application_name varchar,flink_job_id varchar,yarn_application_id varchar,last_error varchar,created_at timestamp,submitted_at timestamp,submit_unknown_at timestamp,submit_reconciled_at timestamp,cold_start_pending boolean default false,recovery_revision bigint default 0,recovery_source varchar,recovery_path varchar,recovery_job_id varchar)");
        tasks = new SyncTaskService(db, flink, yarn, env);
        controller = new SyncTaskController(db, tasks);
        controller.create(form);
        when(flink.uploadJar(any())).thenReturn(map("filename", "x.jar"));
        when(flink.run(anyString(), anyString(), any(), anyString(), any())).thenAnswer(call -> {
            runs.add(call.getArgument(4)); return map("jobid", call.getArgument(3));
        });
    }
    @Test void flinkJobNameIncludesOnlySourceDatabaseAndTable() {
        db.update("update sync_task set source_database='sales',source_table='orders',target_database='ods',target_table='orders_copy' where id=1");
        tasks.start(1);
        org.mockito.ArgumentCaptor<String[]> args = org.mockito.ArgumentCaptor.forClass(String[].class);
        verify(flink).run(anyString(), anyString(), args.capture(), anyString(), any());
        List<String> submitted = Arrays.asList(args.getValue());
        assertEquals("cdc-sales-orders-job-1", submitted.get(submitted.indexOf("--job-name") + 1));
    }

    @Test void checkpointIntervalDefaultsToOffAndCanBeEnabledOrCleared() {
        String query = "select checkpoint_interval_ms from sync_task where id=1";
        assertEquals(0, db.queryForObject(query, Integer.class));
        form.put("checkpointIntervalMs", 30000);
        controller.update(1, form);
        assertEquals(30000, db.queryForObject(query, Integer.class));
        for (Object invalid : Arrays.asList(-1, 999, 3600001, "bad", 1.5)) {
            form.put("checkpointIntervalMs", invalid);
            assertThrows(org.springframework.web.server.ResponseStatusException.class, () -> controller.update(1, form));
        }
        form.remove("checkpointIntervalMs");
        controller.update(1, form);
        assertEquals(0, db.queryForObject(query, Integer.class));
        form.put("checkpointIntervalMs", 0);
        controller.update(1, form);
        tasks.start(1);
        org.mockito.ArgumentCaptor<String[]> args = org.mockito.ArgumentCaptor.forClass(String[].class);
        verify(flink).run(anyString(), anyString(), args.capture(), anyString(), any());
        List<String> submitted = Arrays.asList(args.getValue());
        assertTrue(submitted.contains("--checkpoint-interval"));
        assertEquals("0", submitted.get(submitted.indexOf("--checkpoint-interval") + 1));
        assertFalse(submitted.contains("--checkpoint-dir"));
    }

    @Test void migrationChangesOnlyTheDefaultInterval() {
        db.execute("alter table sync_task alter column checkpoint_interval_ms set default 30000");
        db.update("insert into sync_task(name) values('before')");
        new org.springframework.jdbc.datasource.init.ResourceDatabasePopulator(
                new org.springframework.core.io.ClassPathResource("db/migration/V12__disable_checkpoint_by_default.sql"))
                .execute(db.getDataSource());
        db.update("insert into sync_task(name) values('after')");
        assertEquals(30000, db.queryForObject("select checkpoint_interval_ms from sync_task where name='before'", Integer.class));
        assertEquals(0, db.queryForObject("select checkpoint_interval_ms from sync_task where name='after'", Integer.class));
    }

    @Test void yarnApplicationNameIncludesSourceDatabaseAndTable() {
        env.setProperty("flink.deployment-mode", "yarn-application");
        db.update("update sync_task set source_database='sales',source_table='orders' where id=1");
        when(yarn.submit(any(), anyString(), anyList(), anyString(), any(), anyString()))
                .thenReturn(new YarnApplicationClient.Submission("application_1_1", ""));
        tasks.start(1);
        org.mockito.ArgumentCaptor<String> name = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(yarn).submit(any(), anyString(), anyList(), name.capture(), any(), anyString());
        assertTrue(name.getValue().matches("cdc-task-sales-orders-job-1-[0-9a-f]{8}"), name.getValue());
    }

    @Test void yarnApplicationNameFitsDatabaseColumnForMaximumSourceNames() {
        env.setProperty("flink.deployment-mode", "yarn-application");
        db.update("update sync_task set source_database=?,source_table=? where id=1", repeat("d", 128), repeat("t", 128));
        when(yarn.submit(any(), anyString(), anyList(), anyString(), any(), anyString()))
                .thenReturn(new YarnApplicationClient.Submission("application_1_1", ""));
        tasks.start(1);
        org.mockito.ArgumentCaptor<String> name = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(yarn).submit(any(), anyString(), anyList(), name.capture(), any(), anyString());
        assertTrue(name.getValue().length() <= 191, name.getValue());
        assertTrue(name.getValue().startsWith("cdc-task-" + repeat("d", 100)), name.getValue());
        assertTrue(name.getValue().matches("cdc-task-[dt-]+-1-[0-9a-f]{8}-[0-9a-f]+"), name.getValue());
    }

    @Test void taskMemoryIsSavedPassedToYarnAndCanBeCleared() {
        form.put("jobmanagerMemoryMb", 2048);
        form.put("taskmanagerMemoryMb", 4096);
        controller.update(1, form);
        assertEquals(2048, db.queryForObject("select jobmanager_memory_mb from sync_task", Integer.class));
        env.setProperty("flink.deployment-mode", "yarn-application");
        when(yarn.submit(any(), anyString(), anyList(), anyString(), any(), anyString(), eq(2048), eq(4096)))
                .thenReturn(new YarnApplicationClient.Submission("application_1_1", ""));
        tasks.start(1);
        verify(yarn).submit(any(), anyString(), anyList(), anyString(), any(), anyString(), eq(2048), eq(4096));
        db.update("update sync_task set status='FAILED'");
        form.put("jobmanagerMemoryMb", null);
        form.put("taskmanagerMemoryMb", null);
        controller.update(1, form);
        assertNull(db.queryForObject("select jobmanager_memory_mb from sync_task", Integer.class));
        assertNull(db.queryForObject("select taskmanager_memory_mb from sync_task", Integer.class));
    }

    @Test void advancedSettingsRoundTripAndBackendChangesBlockAutomaticRecovery() {
        form.put("stateBackend", "rocksdb");
        form.put("checkpointIncremental", true);
        form.put("checkpointTimeoutMs", 120000);
        form.put("checkpointMinPauseMs", 0);
        form.put("checkpointTolerableFailures", 0);
        controller.update(1, form);
        assertEquals("rocksdb", db.queryForObject("select state_backend from sync_task", String.class));
        assertEquals(0, db.queryForObject("select checkpoint_min_pause_ms from sync_task", Integer.class));
        db.update("update sync_task set recovery_job_id='12345678901234567890123456789012'");
        assertTrue(assertThrows(IllegalStateException.class, () -> tasks.start(1)).getMessage().contains("状态后端"));
        tasks.start(1, RestorePlan.coldStart());
        assertFalse(runs.get(0).restores());
    }

    static Map<String,Object> map(Object... pairs) {
        Map<String,Object> result = new HashMap<>();
        for (int i=0;i<pairs.length;i+=2) result.put((String)pairs[i],pairs[i+1]);
        return result;
    }
    static Map zero() { return map("counts",map("completed",0,"restored",0),"latest",map()); }
    static String path(String job) { return "file:///checkpoints/1/"+job+"/chk-4"; }
    static Map completed(String job) { return map("counts",map("completed",2),"latest",map("completed",map("id",4,"status","COMPLETED","discarded",false,"is_savepoint",false,"external_path",path(job)))); }
    String startSession() { return (String)tasks.start(1).get("jobId"); }
    void stopSession(String job) {
        tasks.stop(1); when(flink.status(job)).thenReturn(map("state","CANCELED")); tasks.syncRunningStatuses();
    }
    @Test void coldStartFailureKeepsBaselineAndSuccessfulRetryClearsIt() {
        String old="file:///checkpoints/1/old/chk-4";
        db.update("update sync_task set recovery_source='checkpoint',recovery_path=?",old);
        when(flink.overview()).thenThrow(new IllegalStateException("original failure"));
        assertThrows(IllegalStateException.class,()->tasks.start(1,RestorePlan.coldStart()));
        assertEquals(old,saved());
        assertTrue(db.queryForObject("select last_error from sync_task",String.class).contains("original failure"));
        doReturn("ok").when(flink).overview();
        tasks.start(1,RestorePlan.coldStart()); assertNull(saved()); assertFalse(runs.get(0).restores());
    }
    @Test void yarnApplicationIdentityAloneDoesNotClearColdStartBaseline() {
        env.setProperty("flink.deployment-mode","yarn-application");
        String old="file:///checkpoints/1/old/chk-4";
        db.update("update sync_task set recovery_source='checkpoint',recovery_path=?",old);
        when(yarn.submit(any(),anyString(),anyList(),anyString(),any(),anyString())).thenReturn(new YarnApplicationClient.Submission("application_1_1",""));
        tasks.start(1,RestorePlan.coldStart()); assertEquals(old,saved());
        tasks=new SyncTaskService(db,flink,yarn,env);
        when(yarn.state("application_1_1")).thenReturn("State : RUNNING"); poll(); assertEquals(old,saved());
        String job=db.queryForObject("select recovery_job_id from sync_task",String.class);
        YarnFlinkJobMonitor monitor=mock(YarnFlinkJobMonitor.class);
        org.springframework.test.util.ReflectionTestUtils.setField(tasks,"yarnMonitor",monitor);
        when(monitor.observe(anyString(),anyString())).thenReturn(new YarnFlinkJobMonitor.Observation("RUNNING",null,job,"RUNNING","http://unused",true,"RUNNING",null));
        poll(); assertNull(saved());
        when(monitor.checkpoints(any(),eq(job))).thenReturn(completed(job)); poll(); assertEquals(path(job),saved());
    }
    @Test void delayedYarnReconciliationAfterRestartRetainsBaselineUntilInnerJobConfirmed() {
        env.setProperty("flink.deployment-mode","yarn-application");
        db.update("update sync_task set recovery_source='checkpoint',recovery_path='file:///checkpoints/1/old/chk-4'");
        when(yarn.submit(any(),anyString(),anyList(),anyString(),any(),anyString())).thenThrow(new IllegalStateException("timeout"));
        when(yarn.findByApplicationName(anyString())).thenReturn(Collections.emptyList());
        assertThrows(IllegalStateException.class,()->tasks.start(1,RestorePlan.coldStart())); assertNotNull(saved());
        tasks=new SyncTaskService(db,flink,yarn,env);
        when(yarn.findByApplicationName(anyString())).thenReturn(Collections.singletonList("application_1_1"));
        tasks.reconcile(1); assertNotNull(saved());
        when(yarn.state("application_1_1")).thenReturn("State : RUNNING");
        YarnFlinkJobMonitor monitor=mock(YarnFlinkJobMonitor.class);
        org.springframework.test.util.ReflectionTestUtils.setField(tasks,"yarnMonitor",monitor);
        String job=db.queryForObject("select recovery_job_id from sync_task",String.class);
        when(monitor.observe(anyString(),anyString())).thenReturn(
            new YarnFlinkJobMonitor.Observation("RUNNING",null,"wrong","RUNNING","http://unused",true,"RUNNING",null),
            new YarnFlinkJobMonitor.Observation("RUNNING",null,job,"RUNNING","http://unused",true,"RUNNING",null));
        poll(); assertNotNull(saved()); poll(); assertNull(saved());
    }
    @Test void immediateSessionReconciliationWaitsForConfirmedJobState() {
        db.update("update sync_task set recovery_source='checkpoint',recovery_path='file:///checkpoints/1/old/chk-4'");
        when(flink.run(anyString(),anyString(),any(),anyString(),any())).thenThrow(new IllegalStateException("timeout"));
        when(flink.find(anyString())).thenAnswer(call->map("jid",call.getArgument(0),"state","CREATED"));
        String job=(String)tasks.start(1,RestorePlan.coldStart()).get("jobId"); assertNotNull(saved());
        when(flink.status(job)).thenReturn(map("jid",job,"state","RUNNING")); poll(); assertNull(saved());
    }
    @Test void unknownColdStartSurvivesRestartAndReconciliationUntilMatchingJobRuns() {
        String old="file:///checkpoints/1/old/chk-4";
        db.update("update sync_task set recovery_source='checkpoint',recovery_path=?",old);
        when(flink.run(anyString(),anyString(),any(),anyString(),any())).thenThrow(new IllegalStateException("timeout"));
        when(flink.find(anyString())).thenReturn(null);
        assertThrows(IllegalStateException.class,()->tasks.start(1,RestorePlan.coldStart())); assertEquals(old,saved());
        String job=db.queryForObject("select recovery_job_id from sync_task",String.class);
        tasks=new SyncTaskService(db,flink,yarn,env);
        when(flink.find(job)).thenReturn(map("jid",job,"state","CREATED")); tasks.reconcile(1); assertEquals(old,saved());
        when(flink.status(job)).thenReturn(map("jid","wrong","state","RUNNING")); poll(); assertEquals(old,saved());
        when(flink.status(job)).thenReturn(map("jid",job,"state","RUNNING")); poll(); assertNull(saved());
    }
    @Test void newCheckpointWinsRaceWithColdConfirmationAndOldAttemptCannotClearIt() {
        db.update("update sync_task set recovery_source='checkpoint',recovery_path='file:///checkpoints/1/old/chk-4'");
        when(flink.run(anyString(),anyString(),any(),anyString(),any())).thenAnswer(call->{
            String job=call.getArgument(3);
            db.update("update sync_task set flink_job_id=?",job);
            when(flink.checkpoints(job)).thenReturn(completed(job));
            Map<String,Object> sample=db.queryForMap("select * from sync_task");
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(tasks,"recordCheckpoint",sample,null);
            org.springframework.test.util.ReflectionTestUtils.invokeMethod(tasks,"confirmColdStart",sample);
            return map("jobid",job);
        });
        String job=(String)tasks.start(1,RestorePlan.coldStart()).get("jobId"); assertEquals(path(job),saved());
        Map<String,Object> stale=db.queryForMap("select * from sync_task"); stale.put("cold_start_pending",true);
        db.update("update sync_task set submit_attempt_id='new-attempt',cold_start_pending=true");
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(tasks,"confirmColdStart",stale);
        assertEquals(path(job),saved());
    }
    String saved() { return db.queryForObject("select recovery_path from sync_task", String.class); }
    void poll() { tasks.syncRunningStatuses(); }
    @Test void sessionPollPersistsAndStartUsesOnlyPersistedBaseline() {
        String a = startSession(); assertFalse(runs.get(0).restores());
        when(flink.checkpoints(a)).thenReturn(completed(a));
        when(flink.status(a)).thenReturn(map("state","RUNNING")); poll();
        assertEquals(path(a), saved());
        stopSession(a); controller.update(1,form); clearInvocations(flink);
        startSession(); assertEquals(path(a), runs.get(1).statePath());
        verify(flink,never()).checkpoints(anyString());
    }
    @Test void noPersistedPointStartsColdIncludingLegacyRows() {
        db.update("update sync_task set recovery_source=null,status='FAILED',recovery_job_id='12345678901234567890123456789012'");
        startSession(); assertFalse(runs.get(0).restores());
    }
    @Test void legacyNonblankPathRestoresWithoutSourceOrRemoteEvidence() {
        String job="12345678901234567890123456789012";
        db.update("update sync_task set recovery_source=null,recovery_path=?,status='FAILED',recovery_job_id=?",path(job),job);
        startSession(); assertEquals(path(job),runs.get(0).statePath());
        verify(flink,never()).checkpoints(anyString());
    }
    @Test void blankPathStartsColdRegardlessOfPreviousJobAndSource() {
        db.update("update sync_task set recovery_source='checkpoint',recovery_path='   ',status='FAILED',recovery_job_id='12345678901234567890123456789012'");
        startSession(); assertFalse(runs.get(0).restores());
        verify(flink,never()).checkpoints(anyString());
    }
    @Test void automaticSavepointBaselineRemainsCompatible() {
        env.setProperty("flink.savepoint-dir","file:///save");
        db.update("update sync_task set recovery_source='savepoint',recovery_path='file:///save/savepoint-abc',status='FAILED'");
        startSession(); assertEquals(RestorePlan.Source.SAVEPOINT,runs.get(0).source());
        assertEquals("file:///save/savepoint-abc",runs.get(0).statePath());
    }
    @Test void invalidNonblankLegacyPathFailsInsteadOfColdStarting() {
        db.update("update sync_task set recovery_source=null,recovery_path='file:///other/chk-4'");
        assertThrows(IllegalArgumentException.class,()->tasks.start(1));
        verifyNoInteractions(flink,yarn);
    }
    @Test void failedOrInvalidPollKeepsBaselineAndStillSynchronizesStatus() {
        String a=startSession(); when(flink.checkpoints(a)).thenReturn(completed(a));
        when(flink.status(a)).thenReturn(map("state","RUNNING")); poll();
        Map discarded=completed(a); ((Map)((Map)discarded.get("latest")).get("completed")).put("discarded",true);
        when(flink.checkpoints(a)).thenThrow(new IllegalStateException("unavailable")).thenReturn(discarded,completed("other"),zero());
        for(int i=0;i<4;i++) { poll(); assertEquals(path(a), saved()); }
        when(flink.status(a)).thenReturn(map("state","FAILED")); poll();
        assertEquals("FAILED",db.queryForObject("select status from sync_task",String.class));
    }
    @Test void savepointSurvivesUntilCompletedCheckpointAndFailureNeverFallsBack() {
        env.setProperty("flink.savepoint-dir","file:///save");
        RestorePlan explicit=RestorePlan.of(RestorePlan.Source.SAVEPOINT,"file:///save/savepoint-abc",false,
                new io.defy.cdc.restore.TaskStateLocations(1,"file:///checkpoints","file:///save"));
        String a=(String)tasks.start(1,explicit).get("jobId");
        when(flink.status(a)).thenReturn(map("state","RUNNING")); when(flink.checkpoints(a)).thenReturn(zero()); poll();
        assertEquals(explicit.statePath(),saved());
        when(flink.checkpoints(a)).thenReturn(completed(a)); poll(); assertEquals(path(a),saved());
        stopSession(a);
        when(flink.run(anyString(),anyString(),any(),anyString(),any())).thenThrow(new IllegalStateException("restore failed"));
        when(flink.find(anyString())).thenReturn(null);
        assertThrows(IllegalStateException.class,()->tasks.start(1)); assertEquals(path(a),saved());
        assertEquals("UNKNOWN",db.queryForObject("select status from sync_task",String.class));
    }
    @Test void oldAttemptAndOutOfOrderPollCannotOverwriteNewerState() {
        String a=startSession(); when(flink.status(a)).thenReturn(map("state","RUNNING"));
        Map<String,Object> stale=db.queryForMap("select * from sync_task");
        when(flink.checkpoints(a)).thenReturn(completed(a)); poll();
        long revision=db.queryForObject("select recovery_revision from sync_task",Long.class);
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(tasks,"recordCheckpoint",stale,null);
        assertEquals(revision,db.queryForObject("select recovery_revision from sync_task",Long.class));
        stopSession(a); String b=startSession();
        org.springframework.test.util.ReflectionTestUtils.invokeMethod(tasks,"recordCheckpoint",stale,null);
        assertEquals(b,db.queryForObject("select recovery_job_id from sync_task",String.class));
        Map older=completed(b); Map cp=(Map)((Map)older.get("latest")).get("completed"); cp.put("id",2); cp.put("external_path",path(b).replace("chk-4","chk-2"));
        when(flink.checkpoints(b)).thenReturn(completed(b),older); when(flink.status(b)).thenReturn(map("state","RUNNING"));
        poll(); poll(); assertEquals(path(b),saved());
    }
    @Test void explicitColdStartCannotBypassNonTerminalTaskProtection() {
        for(String status:Arrays.asList("RUNNING","SUBMITTING","STOPPING","UNKNOWN")) {
            db.update("update sync_task set status=?",status);
            assertThrows(IllegalStateException.class,()->tasks.start(1,RestorePlan.coldStart()));
        }
        verifyNoInteractions(flink,yarn);
    }
    @Test void yarnPollUsesApplicationProxyAndRestartsFromPersistedPath() {
        env.setProperty("flink.deployment-mode","yarn-application");
        when(yarn.submit(any(),anyString(),anyList(),anyString(),any(),anyString())).thenAnswer(call->{
            runs.add(call.getArgument(4)); return new YarnApplicationClient.Submission("application_1_1",""); });
        tasks.start(1); String job=db.queryForObject("select recovery_job_id from sync_task",String.class);
        org.springframework.web.client.RestTemplate rest=new org.springframework.web.client.RestTemplate();
        YarnFlinkJobMonitor monitor=new YarnFlinkJobMonitor(env,rest);
        org.springframework.test.util.ReflectionTestUtils.setField(tasks,"yarnMonitor",monitor);
        org.springframework.test.web.client.MockRestServiceServer server=org.springframework.test.web.client.MockRestServiceServer.bindTo(rest).build();
        server.expect(org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo("http://rm/proxy/application_1_1/jobs/overview"))
            .andRespond(org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess("{\"jobs\":[{\"jid\":\""+job+"\",\"state\":\"RUNNING\"}]}",org.springframework.http.MediaType.APPLICATION_JSON));
        try {
            server.expect(org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo("http://rm/proxy/application_1_1/jobs/"+job+"/checkpoints"))
                .andRespond(org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess(new com.fasterxml.jackson.databind.ObjectMapper().writeValueAsString(completed(job)),org.springframework.http.MediaType.APPLICATION_JSON));
        } catch(Exception e) { throw new RuntimeException(e); }
        when(yarn.state("application_1_1")).thenReturn("State : RUNNING\nTracking-URL : http://rm/proxy/application_1_1");
        poll(); server.verify(); assertEquals(path(job),saved()); verifyNoInteractions(flink);
        when(yarn.state("application_1_1")).thenReturn("State : KILLED"); poll();
        tasks.start(1); assertEquals(path(job),runs.get(1).statePath());
    }
}
