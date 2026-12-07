package io.defy.cdc.service;

import io.defy.cdc.flink.FlinkRestClient;
import org.junit.jupiter.api.Test;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;

import java.lang.reflect.Method;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.*;
import static org.mockito.Mockito.*;

class SyncTaskServiceTest {
    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final SyncTaskService service = new SyncTaskService(jdbc, mock(FlinkRestClient.class), mock(io.defy.cdc.flink.YarnApplicationClient.class), mock(Environment.class));

    @Test void acceptsNewCatalogTargetAndRejectsConflictsAndComments() throws Exception {
        Method m = SyncTaskService.class.getDeclaredMethod("hasExpectedInsert", String.class, String.class, String.class);
        m.setAccessible(true);
        assertTrue((Boolean) m.invoke(service, "INSERT INTO `lake`.`ods`.`staff` SELECT 1", "ods", "staff"));
        assertTrue((Boolean) m.invoke(service, "-- INSERT INTO lake.bad.nope x\nINSERT INTO lake.ods.staff SELECT 1", "ods", "staff"));
        assertFalse((Boolean) m.invoke(service, "INSERT INTO lake.ods.staff SELECT 'INSERT INTO lake.bad.nope' ; INSERT INTO lake.bad.nope SELECT 1", "ods", "staff"));
        assertFalse((Boolean) m.invoke(service, "INSERT INTO lake.bad.nope SELECT 1", "ods", "staff"));
    }

    @Test void acceptsLegacyUseCatalogAndRejectsOtherCatalog() throws Exception {
        Method m = SyncTaskService.class.getDeclaredMethod("hasExpectedInsert", String.class, String.class, String.class);
        m.setAccessible(true);
        assertTrue((Boolean) m.invoke(service, "USE CATALOG lake; INSERT INTO ods.staff SELECT 1", "ods", "staff"));
        assertFalse((Boolean) m.invoke(service, "USE CATALOG other; INSERT INTO ods.staff SELECT 1", "ods", "staff"));
    }

    @Test void detailsShowTaskScopedCheckpointDirectory() {
        Environment env = mock(Environment.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, mock(FlinkRestClient.class), mock(io.defy.cdc.flink.YarnApplicationClient.class), env);
        when(jdbc.queryForMap("select * from sync_task where id=?", 3L)).thenReturn(new HashMap<>());
        when(env.getRequiredProperty("flink.checkpoint-dir")).thenReturn("file:///tmp/cdc-platform/checkpoints", "s3a://lake/checkpoints/");
        assertEquals("file:///tmp/cdc-platform/checkpoints/3", tasks.status(3L).get("checkpoint_dir"));
        assertEquals("s3a://lake/checkpoints/3", tasks.status(3L).get("checkpoint_dir"));
    }

    @Test void pollsQueuedApplicationWithoutSessionJob() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        io.defy.cdc.flink.YarnApplicationClient yarn = mock(io.defy.cdc.flink.YarnApplicationClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, yarn, mock(Environment.class));
        Map<String,Object> row = new HashMap<>(); row.put("id", 3L); row.put("status", "SUBMITTING"); row.put("yarn_application_id", "application_1_1");
        when(jdbc.queryForList(contains("or yarn_application_id is not null"))).thenReturn(java.util.Collections.singletonList(row));
        when(yarn.state("application_1_1")).thenReturn("State : ACCEPTED\nFinal-State : UNDEFINED", "State : RUNNING\nFinal-State : UNDEFINED", "State : FAILED\nFinal-State : UNDEFINED");
        tasks.syncRunningStatuses();
        verify(jdbc).update(contains("and yarn_application_id=?"), eq("SUBMITTING"), eq("SUBMITTING"), isNull(), eq(3L), eq("application_1_1"), eq("SUBMITTING"));
        tasks.syncRunningStatuses();
        verify(jdbc).update(contains("and yarn_application_id=?"), eq("RUNNING"), eq("RUNNING"), isNull(), eq(3L), eq("application_1_1"), eq("SUBMITTING"));
        tasks.syncRunningStatuses();
        verify(jdbc).update(contains("and yarn_application_id=?"), eq("FAILED"), eq("FAILED"), eq("YARN Application 状态为 FAILED"), eq(3L), eq("application_1_1"), eq("SUBMITTING"));
        verifyNoInteractions(flink);
    }

    @Test void statusDetailExposesBothLayersWithoutStoringAnInnerJobId() {
        Environment env = mock(Environment.class);
        io.defy.cdc.flink.YarnApplicationClient yarn = mock(io.defy.cdc.flink.YarnApplicationClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, mock(FlinkRestClient.class), yarn, env);
        when(env.getRequiredProperty("flink.checkpoint-dir")).thenReturn("file:///tmp/cdc-platform/checkpoints");
        Map<String,Object> row = new HashMap<>(); row.put("id", 9L); row.put("status", "RUNNING"); row.put("yarn_application_id", "application_9_9");
        when(jdbc.queryForMap("select * from sync_task where id=?", 9L)).thenReturn(row, new HashMap<>(row));
        when(yarn.state("application_9_9")).thenReturn("State : RUNNING\nFinal-State : UNDEFINED");
        Map<String,Object> detail = tasks.status(9L);
        assertEquals("RUNNING", detail.get("yarn_state"));
        assertEquals("UNDEFINED", detail.get("yarn_final_state"));
        // No trusted JobManager address in this report: the inner job must not be reported as RUNNING.
        assertEquals("UNKNOWN", detail.get("yarn_flink_job_state"));
        assertNull(detail.get("flink_job_id"));
        org.mockito.ArgumentCaptor<String> sql = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(jdbc, atLeastOnce()).update(sql.capture(), any(), any(), any(), any(), any(), any());
        for (String statement : sql.getAllValues()) assertFalse(statement.contains("flink_job_id"), statement);
    }

    @Test void stoppingYarnTaskIsNotReopenedByARunningContainer() {
        io.defy.cdc.flink.YarnApplicationClient yarn = mock(io.defy.cdc.flink.YarnApplicationClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, mock(FlinkRestClient.class), yarn, mock(Environment.class));
        Map<String,Object> row = new HashMap<>(); row.put("id", 10L); row.put("status", "STOPPING"); row.put("yarn_application_id", "application_10_10");
        when(jdbc.queryForList(contains("or yarn_application_id is not null"))).thenReturn(java.util.Collections.singletonList(row));
        when(yarn.state("application_10_10")).thenReturn("State : RUNNING\nFinal-State : UNDEFINED");
        tasks.syncRunningStatuses();
        verify(jdbc, never()).update(anyString(), any(), any(), any(), any(), any(), any());
    }

    @Test void stoppingYarnApplicationIsCanceledOnceItReachesAFinalState() {
        io.defy.cdc.flink.YarnApplicationClient yarn = mock(io.defy.cdc.flink.YarnApplicationClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, mock(FlinkRestClient.class), yarn, mock(Environment.class));
        Map<String,Object> row = new HashMap<>(); row.put("id", 11L); row.put("status", "STOPPING"); row.put("yarn_application_id", "application_11_11");
        when(jdbc.queryForList(contains("or yarn_application_id is not null"))).thenReturn(java.util.Collections.singletonList(row));
        when(yarn.state("application_11_11")).thenReturn("State : FINISHED\nFinal-State : SUCCEEDED");
        tasks.syncRunningStatuses();
        verify(jdbc).update(contains("and yarn_application_id=?"), eq("CANCELED"), eq("CANCELED"), isNull(), eq(11L), eq("application_11_11"), eq("STOPPING"));
    }

    @Test void stopWithoutAReconcilableAttemptIsParkedInsteadOfReportedStopped() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        io.defy.cdc.flink.YarnApplicationClient yarn = mock(io.defy.cdc.flink.YarnApplicationClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, yarn, mock(Environment.class));
        Map<String,Object> row = new HashMap<>(); row.put("id", 7L); row.put("status", "SUBMITTING"); row.put("submit_attempt_id", "a-7");
        when(jdbc.queryForMap("select * from sync_task where id=?", 7L)).thenReturn(row);
        when(jdbc.update(contains("set status='STOPPING'"), eq(7L), eq("a-7"))).thenReturn(1);
        assertEquals("UNKNOWN", tasks.stop(7L).get("status"));
        verifyNoInteractions(flink);
        verifyNoInteractions(yarn);
        verify(jdbc).update(contains("set status='UNKNOWN'"), anyString(), eq(7L), eq("STOPPING"), eq("a-7"));
        verify(jdbc, never()).update(contains("set status='CANCELED'"), any(), any(), any(), any());
    }

    @Test void stopWithoutAFoundRemoteJobStaysUnresolved() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, mock(io.defy.cdc.flink.YarnApplicationClient.class), mock(Environment.class));
        Map<String,Object> row = new HashMap<>(); row.put("id", 9L); row.put("status", "SUBMITTING"); row.put("submit_attempt_id", "a-9"); row.put("flink_job_reference", "ref-9");
        when(jdbc.queryForMap("select * from sync_task where id=?", 9L)).thenReturn(row);
        when(jdbc.update(contains("set status='STOPPING'"), eq(9L), eq("a-9"))).thenReturn(1);
        when(flink.find("ref-9")).thenReturn(null); // one unanswered lookup is not proof of absence
        assertEquals("UNKNOWN", tasks.stop(9L).get("status"));
        verify(flink, never()).cancel(anyString());
        verify(jdbc, never()).update(contains("set status='CANCELED'"), any(), any(), any(), any());
        verify(jdbc).update(contains("set status='UNKNOWN'"), anyString(), eq(9L), eq("STOPPING"), eq("a-9"));
    }

    @Test void stopCancelsAJobWhoseIdArrivedAfterTheClaim() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, mock(io.defy.cdc.flink.YarnApplicationClient.class), mock(Environment.class));
        // First read (before the claim) has no id yet, the second read after the claim has it: the race must not lose the job.
        Map<String,Object> stale = new HashMap<>(); stale.put("id", 6L); stale.put("status", "SUBMITTING"); stale.put("submit_attempt_id", "a-6");
        Map<String,Object> fresh = new HashMap<>(); fresh.put("id", 6L); fresh.put("status", "STOPPING"); fresh.put("flink_job_id", "job-6"); fresh.put("submit_attempt_id", "a-6");
        when(jdbc.queryForMap("select * from sync_task where id=?", 6L)).thenReturn(stale, fresh);
        when(jdbc.update(contains("set status='STOPPING'"), eq(6L), eq("a-6"))).thenReturn(1);
        assertEquals("STOPPING", tasks.stop(6L).get("status"));
        verify(flink).cancel("job-6");
        verify(jdbc, never()).update(contains("set status='CANCELED'"), any(), any(), any(), any());
    }

    @Test void stopIsCasGuardedAgainstANewerAttempt() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, mock(io.defy.cdc.flink.YarnApplicationClient.class), mock(Environment.class));
        Map<String,Object> stale = new HashMap<>(); stale.put("id", 6L); stale.put("status", "SUBMITTING"); stale.put("submit_attempt_id", "a-6");
        Map<String,Object> newer = new HashMap<>(); newer.put("id", 6L); newer.put("status", "RUNNING"); newer.put("flink_job_id", "job-b6"); newer.put("submit_attempt_id", "b-6");
        when(jdbc.queryForMap("select * from sync_task where id=?", 6L)).thenReturn(stale, newer);
        when(jdbc.update(contains("set status='STOPPING'"), eq(6L), eq("a-6"))).thenReturn(1);
        assertThrows(IllegalStateException.class, () -> tasks.stop(6L));
        // The newer attempt's job must never be cancelled by a stop issued for the previous attempt.
        verify(flink, never()).cancel(anyString());
    }

    @Test void stopWithRemoteJobLeavesStoppingUntilPollConfirmsCancellation() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        io.defy.cdc.flink.YarnApplicationClient yarn = mock(io.defy.cdc.flink.YarnApplicationClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, yarn, mock(Environment.class));
        Map<String,Object> row = new HashMap<>(); row.put("id", 8L); row.put("status", "RUNNING"); row.put("flink_job_id", "job-8");
        when(jdbc.queryForMap("select * from sync_task where id=?", 8L)).thenReturn(row);
        when(jdbc.update(contains("set status='STOPPING'"), eq(8L), anyString())).thenReturn(1);
        assertEquals("STOPPING", tasks.stop(8L).get("status"));
        verify(flink).cancel("job-8");
        verify(jdbc, never()).update(contains("set status='CANCELED'"), anyLong());
    }

    @Test void pollsDoNotReleaseStoppingJobUntilTerminalReport() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, mock(io.defy.cdc.flink.YarnApplicationClient.class), mock(Environment.class));
        Map<String,Object> row = new HashMap<>(); row.put("id", 8L); row.put("flink_job_id", "job8"); row.put("status", "RUNNING");
        when(jdbc.queryForList(contains("or yarn_application_id is not null"))).thenReturn(java.util.Collections.singletonList(row));
        when(flink.status("job8")).thenReturn(java.util.Collections.singletonMap("state", "CANCELLING"), java.util.Collections.singletonMap("state", "RUNNING"), java.util.Collections.singletonMap("state", "CANCELED"));
        tasks.syncRunningStatuses();
        verify(jdbc).update(endsWith("and flink_job_id=? and status=?"), eq("STOPPING"), eq(8L), eq("job8"), eq("RUNNING"));
        row.put("status", "STOPPING");
        tasks.syncRunningStatuses();
        verify(jdbc, never()).update(anyString(), eq("RUNNING"), eq(8L), eq("job8"), anyString());
        tasks.syncRunningStatuses();
        verify(jdbc).update(endsWith("and flink_job_id=? and status=?"), eq("CANCELED"), eq(8L), eq("job8"), eq("STOPPING"));
    }

    // --- submission attempt identity, remote reconciliation and the no-id timeout ---

    private Environment sessionEnv() {
        when(jdbc.update(contains("submit_attempt_id=?,flink_job_reference=?"), any(), any(), any(), any(), any(), any(), any())).thenReturn(1);
        when(jdbc.update(contains("set recovery_job_id=?"), any(), any(), any(), any())).thenReturn(1);
        Environment env = mock(Environment.class);
        when(env.getProperty("flink.job-jar")).thenReturn("pom.xml");
        when(env.getProperty("flink.deployment-mode", "session")).thenReturn("session");
        when(env.getRequiredProperty("flink.checkpoint-dir")).thenReturn("file:///tmp/cdc-platform/checkpoints");
        return env;
    }

    private Map<String,Object> startableTask() {
        Map<String,Object> row = new HashMap<>();
        row.put("status", "DRAFT"); row.put("recovery_source", "cold-start"); row.put("recovery_revision", 0L);
        row.put("id", 1L); row.put("source_id", 1L); row.put("sql_script", "PRINT 'hello'");
        row.put("checkpoint_interval_ms", 30000); row.put("parallelism", 1);
        return row;
    }

    @Test void startPersistsTheAttemptThenPinsTheFlinkJobId() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, mock(io.defy.cdc.flink.YarnApplicationClient.class), sessionEnv());
        when(jdbc.queryForMap("select * from sync_task where id=?", 1L)).thenReturn(startableTask());
        when(jdbc.queryForMap("select * from data_source where id=?", 1L)).thenReturn(new HashMap<>());
        when(jdbc.update(contains("submit_attempt_id=?,flink_job_reference=?"), any(), any(), any(), any())).thenReturn(1);
        when(jdbc.update(contains("set status='RUNNING'"), any(), any(), any())).thenReturn(1);
        when(flink.uploadJar(any(java.io.File.class))).thenReturn(java.util.Collections.singletonMap("filename", "http://host/jars/abc.jar"));
        when(flink.run(anyString(), anyString(), any(), anyString(), any())).thenAnswer(call -> {
            Map<String,Object> answer = new HashMap<>();
            answer.put("jobid", call.getArgument(3));
            return answer;
        });

        Map<String,Object> started = tasks.start(1L);

        org.mockito.ArgumentCaptor<String> claim = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(jdbc).update(claim.capture(), any(), any(), any(), any(), any(), any(), any());
        assertTrue(claim.getValue().contains("submit_attempt_id=?"), claim.getValue());
        assertTrue(claim.getValue().contains("flink_job_reference=?"), claim.getValue());
        assertTrue(claim.getValue().contains("status in " + TaskMutation.INACTIVE), claim.getValue());

        org.mockito.ArgumentCaptor<String> pinned = org.mockito.ArgumentCaptor.forClass(String.class);
        verify(flink).run(anyString(), anyString(), any(), pinned.capture(), any());
        assertEquals(pinned.getValue(), started.get("jobId"));
        verify(jdbc).update(contains("and submit_attempt_id=?"), eq(pinned.getValue()), eq(1L), eq(String.valueOf(started.get("attemptId"))));
    }

    @Test void startKeepsASingleUnansweredLookupUnresolved() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, mock(io.defy.cdc.flink.YarnApplicationClient.class), sessionEnv());
        when(jdbc.queryForMap("select * from sync_task where id=?", 1L)).thenReturn(startableTask());
        when(jdbc.queryForMap("select * from data_source where id=?", 1L)).thenReturn(new HashMap<>());
        when(jdbc.update(contains("submit_attempt_id=?,flink_job_reference=?"), any(), any(), any(), any())).thenReturn(1);
        when(flink.uploadJar(any(java.io.File.class))).thenReturn(java.util.Collections.singletonMap("filename", "/jars/abc.jar"));
        when(flink.run(anyString(), anyString(), any(), anyString(), any())).thenThrow(new IllegalStateException("read timed out"));
        when(flink.find(anyString())).thenReturn(null); // one lookup that finds nothing is not proof

        assertThrows(SyncTaskService.UnresolvedSubmissionException.class, () -> tasks.start(1L));
        verify(jdbc).update(contains("set status='UNKNOWN'"), contains("不构成未提交的证明"), eq(1L), eq("SUBMITTING"), anyString());
        verify(jdbc, never()).update(contains("set status='FAILED'"), any(), any(), any());
    }

    @Test void startKeepsUnknownWhenTheWriteBackFailsAfterSubmitting() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, mock(io.defy.cdc.flink.YarnApplicationClient.class), sessionEnv());
        when(jdbc.queryForMap("select * from sync_task where id=?", 1L)).thenReturn(startableTask());
        when(jdbc.queryForMap("select * from data_source where id=?", 1L)).thenReturn(new HashMap<>());
        when(jdbc.update(contains("submit_attempt_id=?,flink_job_reference=?"), any(), any(), any(), any())).thenReturn(1);
        when(flink.uploadJar(any(java.io.File.class))).thenReturn(java.util.Collections.singletonMap("filename", "/jars/abc.jar"));
        when(flink.run(anyString(), anyString(), any(), anyString(), any())).thenAnswer(call -> {
            Map<String,Object> answer = new HashMap<>(); answer.put("jobid", call.getArgument(3)); return answer;
        });
        // The remote job started, then the platform could not record its id: that is unknown, never a retryable FAILED.
        when(jdbc.update(contains("set status='RUNNING'"), any(), any(), any())).thenThrow(new org.springframework.dao.DataAccessResourceFailureException("db down"));

        assertThrows(SyncTaskService.UnresolvedSubmissionException.class, () -> tasks.start(1L));
        verify(jdbc).update(contains("set status='UNKNOWN'"), anyString(), eq(1L), eq("SUBMITTING"), anyString());
        verify(jdbc, never()).update(contains("set status='FAILED'"), any(), any(), any());
    }

    @Test void startParksAnUnverifiableSubmissionAsUnknown() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, mock(io.defy.cdc.flink.YarnApplicationClient.class), sessionEnv());
        when(jdbc.queryForMap("select * from sync_task where id=?", 1L)).thenReturn(startableTask());
        when(jdbc.queryForMap("select * from data_source where id=?", 1L)).thenReturn(new HashMap<>());
        when(jdbc.update(contains("submit_attempt_id=?,flink_job_reference=?"), any(), any(), any(), any())).thenReturn(1);
        when(flink.uploadJar(any(java.io.File.class))).thenReturn(java.util.Collections.singletonMap("filename", "/jars/abc.jar"));
        when(flink.run(anyString(), anyString(), any(), anyString(), any())).thenThrow(new IllegalStateException("read timed out"));
        when(flink.find(anyString())).thenThrow(new IllegalStateException("Connection refused"));

        assertThrows(SyncTaskService.UnresolvedSubmissionException.class, () -> tasks.start(1L));
        verify(jdbc).update(contains("set status='UNKNOWN'"), contains("提交结果未知"), eq(1L), eq("SUBMITTING"), anyString());
        verify(jdbc, never()).update(contains("set status='FAILED'"), any(), any(), any());
    }

    @Test void watchdogKeepsASingleMissingLookupUnresolved() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, mock(io.defy.cdc.flink.YarnApplicationClient.class), mock(Environment.class));
        Map<String,Object> row = new HashMap<>();
        row.put("id", 4L); row.put("status", "SUBMITTING"); row.put("submit_attempt_id", "a-4"); row.put("flink_job_reference", "ref-4");
        when(jdbc.queryForList(contains("coalesce(submit_reconciled_at"), (Object) any())).thenReturn(java.util.Collections.singletonList(row));
        when(flink.find("ref-4")).thenReturn(null);

        tasks.syncRunningStatuses();

        // One look that finds nothing is not proof: the watchdog may not turn the task retryable.
        verify(jdbc).update(contains("set status='UNKNOWN'"), contains("单次未查到不构成未提交的证明"), eq(4L), eq("SUBMITTING"), eq("a-4"));
        verify(jdbc, never()).update(contains("set status=?"), eq("FAILED"), any(), any(), any(), any());
        verify(jdbc, never()).update(contains("set status=?"), eq("CANCELED"), any(), any(), any(), any());
        verify(jdbc, never()).update(contains("set status='FAILED',last_error='提交超时"), any(), any());
    }

    @Test void watchdogParksAnUnreachableClusterAsUnknown() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, mock(io.defy.cdc.flink.YarnApplicationClient.class), mock(Environment.class));
        Map<String,Object> row = new HashMap<>();
        row.put("id", 4L); row.put("status", "SUBMITTING"); row.put("submit_attempt_id", "a-4"); row.put("flink_job_reference", "ref-4");
        when(jdbc.queryForList(contains("coalesce(submit_reconciled_at"), (Object) any())).thenReturn(java.util.Collections.singletonList(row));
        when(flink.find("ref-4")).thenThrow(new IllegalStateException("Connection refused"));

        tasks.syncRunningStatuses();

        verify(jdbc).update(contains("set status='UNKNOWN'"), contains("提交结果未知"), eq(4L), eq("SUBMITTING"), eq("a-4"));
        verify(jdbc, never()).update(contains("set status=?"), eq("FAILED"), any(), any(), any(), any());    }

    @Test void watchdogFindsAYarnApplicationByItsPersistedName() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        io.defy.cdc.flink.YarnApplicationClient yarn = mock(io.defy.cdc.flink.YarnApplicationClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, yarn, mock(Environment.class));
        Map<String,Object> row = new HashMap<>();
        row.put("id", 5L); row.put("status", "SUBMITTING"); row.put("submit_attempt_id", "a-5"); row.put("yarn_application_name", "cdc-task-5-abcdef12");
        when(jdbc.queryForList(contains("coalesce(submit_reconciled_at"), (Object) any())).thenReturn(java.util.Collections.singletonList(row));
        when(yarn.findByApplicationName("cdc-task-5-abcdef12")).thenReturn(java.util.Collections.singletonList("application_5_5"));

        tasks.syncRunningStatuses();

        verify(jdbc).update(contains("flink_job_id=coalesce"), eq("SUBMITTING"), isNull(), eq("application_5_5"), eq(5L), eq("SUBMITTING"), eq("a-5"));
        verifyNoInteractions(flink);
    }

    @Test void operatorVerificationIsRecordedAndRefusedWhileTheRemoteJobLives() {
        FlinkRestClient flink = mock(FlinkRestClient.class);
        SyncTaskService tasks = new SyncTaskService(jdbc, flink, mock(io.defy.cdc.flink.YarnApplicationClient.class), mock(Environment.class));
        Map<String,Object> row = new HashMap<>();
        row.put("id", 8L); row.put("status", "UNKNOWN"); row.put("submit_attempt_id", "a-8"); row.put("flink_job_reference", "ref-8");
        when(jdbc.queryForMap("select * from sync_task where id=?", 8L)).thenReturn(row);
        when(jdbc.update(contains("set status=?"), eq("FAILED"), contains("人工核实"), eq(8L), eq("a-8"))).thenReturn(1);

        when(flink.find("ref-8")).thenReturn(java.util.Collections.singletonMap("state", "RUNNING"));
        assertThrows(IllegalStateException.class, () -> tasks.resolveUnknown(8L, "FAILED", "已在 YARN UI 确认"));

        when(flink.find("ref-8")).thenReturn(null);
        assertThrows(IllegalArgumentException.class, () -> tasks.resolveUnknown(8L, "FAILED", "  "));
        tasks.resolveUnknown(8L, "failed", "已在 YARN UI 确认无该 application");
        verify(jdbc).update(contains("set status=?"), eq("FAILED"), contains("已在 YARN UI 确认无该 application"), eq(8L), eq("a-8"));
    }

    @Test void printIsNotAnIcebergBindingRequirement() {
        Map<String, Object> body = new HashMap<>();
        body.put("sqlScript", "PRINT 'hello'");
        body.put("targetDatabase", "ods"); body.put("targetTable", "staff");
        service.validateBinding(body);
        verifyNoInteractions(jdbc);
    }
}
