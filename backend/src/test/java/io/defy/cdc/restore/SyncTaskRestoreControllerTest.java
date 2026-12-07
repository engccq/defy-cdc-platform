package io.defy.cdc.restore;

import io.defy.cdc.controller.SyncTaskRestoreController;
import io.defy.cdc.service.SyncTaskService;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.server.ResponseStatusException;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.*;

/** The restore endpoint hands the explicit plan to the submission owner and refuses anything else. */
class SyncTaskRestoreControllerTest {
    private final JdbcTemplate jdbc = mock(JdbcTemplate.class);
    private final SyncTaskService service = mock(SyncTaskService.class);
    private final Environment env = mock(Environment.class);
    private final SyncTaskRestoreController controller = new SyncTaskRestoreController(jdbc, service, env);

    private void checkpointRoot() { when(env.getRequiredProperty("flink.checkpoint-dir")).thenReturn("s3a://lake/flink/checkpoints"); }

    @Test void rejectsARestoreRequestWithoutAnExplicitPath() {
        checkpointRoot();
        Map<String, Object> body = new HashMap<>();
        body.put("mode", "savepoint");
        ResponseStatusException error = assertThrows(ResponseStatusException.class, () -> controller.restore(7, body));
        assertEquals(HttpStatus.BAD_REQUEST, error.getStatus());
        assertTrue(error.getReason().contains("必须显式指定"));
        verifyNoInteractions(service);
    }

    @Test void startsTheTaskFromTheOperatorsCheckpointPath() {
        checkpointRoot();
        when(service.startAsync(eq(7L), any(RestorePlan.class))).thenReturn(Collections.singletonMap("status", "SUBMITTING"));
        Map<String, Object> body = new HashMap<>();
        body.put("mode", "checkpoint");
        body.put("statePath", "s3a://lake/flink/checkpoints/7/5939b6d1faee6a14a700fd8d9404e1ff/chk-12");
        assertEquals("SUBMITTING", controller.restore(7, body).get("status"));

        ArgumentCaptor<RestorePlan> plan = ArgumentCaptor.forClass(RestorePlan.class);
        verify(service).startAsync(eq(7L), plan.capture());
        assertEquals(RestorePlan.Source.CHECKPOINT, plan.getValue().source());
        assertEquals("s3a://lake/flink/checkpoints/7/5939b6d1faee6a14a700fd8d9404e1ff/chk-12", plan.getValue().statePath());
        assertFalse(plan.getValue().allowNonRestoredState());
    }

    @Test void anEmptyBodyUsesOrdinaryStart() {
        when(service.startAsync(7L)).thenReturn(Collections.singletonMap("status", "SUBMITTING"));
        assertEquals("SUBMITTING", controller.restore(7, null).get("status"));
        verify(service).startAsync(7L);
    }

    @Test void optionsExposeTheTaskStateLocationsAndTheStopWithSavepointRecipe() {
        checkpointRoot();
        when(env.getProperty("flink.deployment-mode", "session")).thenReturn("session");
        when(env.getProperty("flink.savepoint-dir", "")).thenReturn("s3a://lake/flink/savepoints");
        Map<String, Object> task = new HashMap<>();
        task.put("id", 7L); task.put("status", "CANCELED");
        when(jdbc.queryForMap("select id,status,deployment_mode from sync_task where id=?", 7L)).thenReturn(task);

        Map<String, Object> options = controller.options(7);
        assertEquals("s3a://lake/flink/checkpoints/7", options.get("checkpointDir"));
        assertEquals("s3a://lake/flink/savepoints", options.get("savepointDir"));
        assertTrue(String.valueOf(options.get("checkpointHint")).contains("s3a://lake/flink/checkpoints/7/<原 Flink Job ID>/chk-<编号>"));
        assertTrue(String.valueOf(options.get("savepointHint")).contains("/jobs/<jobId>/stop"));
    }
}
