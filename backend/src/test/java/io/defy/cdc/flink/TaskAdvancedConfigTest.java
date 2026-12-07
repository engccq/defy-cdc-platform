package io.defy.cdc.flink;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class TaskAdvancedConfigTest {
    @Test void inheritsDefaultsAndPreservesExplicitZeroAndFalse() {
        Map<String,Object> values = new HashMap<>();
        TaskAdvancedConfig.validate(values);
        assertNull(values.get("stateBackend"));
        assertEquals("10 s", TaskAdvancedConfig.value(values, "pause", "10 s", " ms"));
        values.put("checkpointMinPauseMs", 0);
        values.put("checkpointIncremental", false);
        TaskAdvancedConfig.validate(values);
        assertEquals(0, values.get("checkpointMinPauseMs"));
        assertEquals(false, values.get("checkpointIncremental"));
        assertEquals("0 ms", TaskAdvancedConfig.value(values, "checkpointMinPauseMs", "10 s", " ms"));
    }
    @Test void rejectsInvalidBackendAndIncompatibleIncremental() {
        Map<String,Object> values = new HashMap<>();
        values.put("stateBackend", "other");
        assertThrows(IllegalArgumentException.class, () -> TaskAdvancedConfig.validate(values));
        values.put("stateBackend", "hashmap");
        values.put("checkpointIncremental", true);
        assertThrows(IllegalArgumentException.class, () -> TaskAdvancedConfig.validate(values));
        values.put("stateBackend", "rocksdb");
        TaskAdvancedConfig.validate(values);
        values.put("checkpointTimeoutMs", -1);
        assertThrows(IllegalArgumentException.class, () -> TaskAdvancedConfig.validate(values));
    }
}
