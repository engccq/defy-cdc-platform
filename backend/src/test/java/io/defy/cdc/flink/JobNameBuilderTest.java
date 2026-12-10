package io.defy.cdc.flink;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class JobNameBuilderTest {
    @Test void normalizesNamesConsistently() {
        assertEquals("cdc-sales-orders-task-7-7", JobNameBuilder.sessionName("sales", "orders", "同步任务", 7));
        assertEquals("cdc-task-sales-orders-task-7-7-abcdef12", JobNameBuilder.applicationName("sales", "orders", "同步任务", 7, "abcdef123456"));
    }

    @Test void replacesUnsafeCharactersAndCollapsesSeparators() {
        String name = JobNameBuilder.sessionName("sales db", "orders/2026", "订单 #1", 9);
        assertEquals("cdc-sales-db-orders-2026-1-9", name);
        assertTrue(name.matches("[A-Za-z0-9-]+"));
    }

    @Test void boundsLongNamesAndKeepsIdentitySuffix() {
        StringBuilder repeated = new StringBuilder();
        for (int i = 0; i < 300; i++) repeated.append('x');
        String longValue = repeated.toString();
        String name = JobNameBuilder.applicationName(longValue, longValue, longValue, 42, "abcdef123456");
        assertTrue(name.length() <= 160);
        assertTrue(name.contains("-42-abcdef12-"));
        assertTrue(name.matches("[A-Za-z0-9-]+"));
    }
}
