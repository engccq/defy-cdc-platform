package io.defy.cdc.flink;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class TaskMemoryTest {
    @Test void defaultsAndOverridesAreIndependent() {
        assertEquals("1024m", TaskMemory.resolve(null, "1024m"));
        assertEquals("2g", TaskMemory.resolve("", "2g"));
        assertEquals("4096m", TaskMemory.resolve(4096, "1024m"));
        assertEquals(Integer.valueOf(2048), TaskMemory.parse("2048"));
    }
    @Test void rejectsInvalidOrUnsafeValues() {
        for (Object value : new Object[]{0, -1, 512, 1048577, "2g", "2048.5", "2048 -Dother=true"}) {
            assertThrows(IllegalArgumentException.class, () -> TaskMemory.parse(value));
        }
    }
}
