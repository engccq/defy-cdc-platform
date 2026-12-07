package io.defy.cdc.restore;

import io.defy.cdc.flink.FlinkRestClient;
import io.defy.cdc.flink.YarnApplicationClient;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/** The restore entry point: an operator's explicit path, translated to both deployment modes. */
class RestorePlanTest {
    private final TaskStateLocations locations = new TaskStateLocations(7, "s3a://lake/flink/checkpoints/", "s3a://lake/flink/savepoints");

    @Test void coldStartIsTheDefaultAndCarriesNoRestoreState() {
        assertFalse(RestorePlan.parse(new HashMap<>(), locations).restores());
        assertFalse(RestorePlan.parse(null, locations).restores());
        RestorePlan plan = RestorePlan.parse(body("cold-start", null, false), locations);
        assertFalse(plan.restores());
        assertTrue(plan.flinkRestRunFields().isEmpty());
        assertTrue(plan.yarnConfigOptions().isEmpty());
        assertEquals("cold-start", plan.describe().get("mode"));
    }

    @Test void restoreRequiresAnExplicitPathInsteadOfPickingTheLatestState() {
        IllegalArgumentException missing = assertThrows(IllegalArgumentException.class,
                () -> RestorePlan.parse(body("checkpoint", "  ", false), locations));
        assertTrue(missing.getMessage().contains("必须显式指定"));
        assertThrows(IllegalArgumentException.class, () -> RestorePlan.parse(body("savepoint", null, false), locations));
        assertThrows(IllegalArgumentException.class,
                () -> RestorePlan.parse(body("checkpoint", "s3a://lake/flink/checkpoints/7/latest", false), locations));
    }

    @Test void checkpointPathMustBeAConcreteCheckpointOfThisTask() {
        assertEquals("s3a://lake/flink/checkpoints/7/chk-12",
                RestorePlan.parse(body("checkpoint", " s3a://lake/flink/checkpoints/7/chk-12/ ", false), locations).statePath());
        // The task directory itself would make Flink pick the newest checkpoint: rejected.
        assertThrows(IllegalArgumentException.class,
                () -> RestorePlan.parse(body("checkpoint", "s3a://lake/flink/checkpoints/7", false), locations));
        // Another task's state must never be restored into this one.
        IllegalArgumentException otherTask = assertThrows(IllegalArgumentException.class,
                () -> RestorePlan.parse(body("checkpoint", "s3a://lake/flink/checkpoints/8/chk-3", false), locations));
        assertTrue(otherTask.getMessage().contains("不在本任务的 Checkpoint 目录"));
    }

    @Test void savepointMustBeAConcreteSavepointDirectory() {
        assertEquals("s3a://lake/flink/savepoints/savepoint-9f2c-1a",
                RestorePlan.parse(body("savepoint", "s3a://lake/flink/savepoints/savepoint-9f2c-1a", false), locations).statePath());
        // Savepoints triggered with an explicit target directory inside the task checkpoint dir are accepted too.
        assertEquals("s3a://lake/flink/checkpoints/7/savepoints/savepoint-9f2c-1a",
                RestorePlan.parse(body("savepoint", "s3a://lake/flink/checkpoints/7/savepoints/savepoint-9f2c-1a", false), locations).statePath());
        assertThrows(IllegalArgumentException.class,
                () -> RestorePlan.parse(body("savepoint", "s3a://lake/flink/savepoints/anything", false), locations));
        assertThrows(IllegalArgumentException.class,
                () -> RestorePlan.parse(body("savepoint", "s3a://lake/flink/checkpoints/8/savepoints/savepoint-1-2", false), locations));
        assertThrows(IllegalArgumentException.class,
                () -> RestorePlan.parse(body("savepoint", "/var/lib/flink/savepoints/savepoint-1-2", false), locations));
    }

    @Test void rejectsUnsafeOrAmbiguousPaths() {
        assertThrows(IllegalArgumentException.class,
                () -> RestorePlan.parse(body("checkpoint", "s3a://lake/flink/checkpoints/7/chk-1 && rm -rf /", false), locations));
        assertThrows(IllegalArgumentException.class,
                () -> RestorePlan.parse(body("checkpoint", "s3a://lake/flink/checkpoints/7/../8/chk-1", false), locations));
        assertThrows(IllegalArgumentException.class,
                () -> RestorePlan.parse(body("checkpoint", "s3a://lake/flink/checkpoints/7/chk-1", "maybe"), locations));
    }

    @Test void coldStartRejectsARestorePath() {
        assertThrows(IllegalArgumentException.class,
                () -> RestorePlan.parse(body("cold-start", "s3a://lake/flink/savepoints/savepoint-1-2", false), locations));
    }

    @Test void sessionModeGetsRestSavepointFieldsAndYarnModeGetsConfiguration() {
        RestorePlan plan = RestorePlan.parse(body("savepoint", "s3a://lake/flink/savepoints/savepoint-9f2c-1a", true), locations);

        Map<String, Object> fields = plan.flinkRestRunFields();
        assertEquals("s3a://lake/flink/savepoints/savepoint-9f2c-1a", fields.get("savepointPath"));
        assertEquals(Boolean.TRUE, fields.get("allowNonRestoredState"));

        assertEquals(java.util.Arrays.asList(
                "execution.savepoint.path=s3a://lake/flink/savepoints/savepoint-9f2c-1a",
                "execution.savepoint.ignore-unclaimed-state=true"), plan.yarnConfigOptions());
    }

    @Test void restRunBodyCarriesThePathOnlyForARestore() {
        RestorePlan restore = RestorePlan.parse(body("checkpoint", "s3a://lake/flink/checkpoints/7/chk-12", false), locations);
        String restored = FlinkRestClient.runRequestBody("io.defy.cdc.job.CdcJobMain", new String[]{"--sql-base64", "eA=="}, "job-7", restore);
        assertTrue(restored.contains("\"savepointPath\":\"s3a://lake/flink/checkpoints/7/chk-12\""), restored);
        assertTrue(restored.contains("\"allowNonRestoredState\":false"), restored);
        assertTrue(restored.contains("\"programArgsList\":[\"--sql-base64\",\"eA==\"]"), restored);

        String cold = FlinkRestClient.runRequestBody("io.defy.cdc.job.CdcJobMain", new String[]{"--sql-base64", "eA=="}, "job-7", RestorePlan.coldStart());
        assertFalse(cold.contains("savepointPath"), cold);
        assertTrue(cold.contains("\"jobId\":\"job-7\""), cold);
    }

    @Test void yarnCommandCarriesThePathAsClusterConfiguration() {
        RestorePlan restore = RestorePlan.parse(body("savepoint", "s3a://lake/flink/savepoints/savepoint-9f2c-1a", false), locations);
        assertEquals(java.util.Arrays.asList(
                "-Dexecution.savepoint.path=s3a://lake/flink/savepoints/savepoint-9f2c-1a",
                "-Dexecution.savepoint.ignore-unclaimed-state=false"), YarnApplicationClient.restoreOptions(restore));
        assertTrue(YarnApplicationClient.restoreOptions(RestorePlan.coldStart()).isEmpty());
    }

    @Test void taskCheckpointDirectoryMatchesTheSubmissionConfiguration() {
        assertEquals("s3a://lake/flink/checkpoints/7", locations.checkpointDir());
        assertEquals("s3a://lake/flink/checkpoints/7", new TaskStateLocations(7, "s3a://lake/flink/checkpoints", "s3a://lake/flink/savepoints").checkpointDir());
        assertEquals("file:///tmp/cdc-platform/checkpoints/7", new TaskStateLocations(7, "file:///tmp/cdc-platform/checkpoints", null).checkpointDir());
    }

    private Map<String, Object> body(String mode, String statePath, Object allowNonRestoredState) {
        Map<String, Object> body = new HashMap<>();
        body.put("mode", mode);
        if (statePath != null) body.put("statePath", statePath);
        if (allowNonRestoredState != null) body.put("allowNonRestoredState", allowNonRestoredState);
        return body;
    }
}
