package io.defy.cdc.datasource;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MongoDataSourceAdapterTest {
    @Test
    void schemaDoesNotInferDynamicFieldsAndUsesIdAsPrimaryKey() {
        Map<String, Object> schema = new MongoDataSourceAdapter().schema(Collections.emptyMap(), "orders");
        assertEquals(Collections.singletonList("_id"), schema.get("primaryKeys"));
        assertEquals("_id", ((Map<?, ?>) ((java.util.List<?>) schema.get("fields")).get(0)).get("name"));
    }
}
