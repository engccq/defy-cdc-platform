package io.defy.cdc.restore;

import org.junit.jupiter.api.Test;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class AutomaticRestoreTest {
    final String job="12345678901234567890123456789012";
    final TaskStateLocations locations=new TaskStateLocations(1,"file:///checkpoints","");
    Map<String,Object> checkpoint() {
        Map<String,Object> cp=new HashMap<>();
        cp.put("id",4); cp.put("status","COMPLETED"); cp.put("discarded",false); cp.put("is_savepoint",false);
        cp.put("external_path","file:/checkpoints/1/"+job+"/chk-4"); return cp;
    }
    Map stats(Map cp) { return Collections.singletonMap("latest",Collections.singletonMap("completed",cp)); }
    @Test void completedReportAcceptsEquivalentFileUri() {
        assertEquals("file:///checkpoints/1/"+job+"/chk-4",AutomaticRestore.completed(job,stats(checkpoint()),locations).statePath());
    }
    @Test void rejectsIncompleteSavepointDiscardedMissingFlagsAndForeignPaths() {
        for(String key:Arrays.asList("status","discarded","is_savepoint","id","external_path")) {
            Map<String,Object> cp=checkpoint(); cp.remove(key);
            assertThrows(IllegalStateException.class,()->AutomaticRestore.completed(job,stats(cp),locations));
        }
        Object[][] invalid={{"status","IN_PROGRESS"},{"discarded",true},{"is_savepoint",true},{"id",-1},{"external_path","file:///checkpoints/2/"+job+"/chk-4"}};
        for(Object[] pair:invalid) {
            Map<String,Object> cp=checkpoint(); cp.put((String)pair[0],pair[1]);
            assertThrows(IllegalStateException.class,()->AutomaticRestore.completed(job,stats(cp),locations));
        }
    }
    @Test void noCompletedCheckpointDoesNotProduceAReplacement() {
        assertNull(AutomaticRestore.completed(job,Collections.singletonMap("latest",Collections.emptyMap()),locations));
        assertNull(AutomaticRestore.completed(job,null,locations));
    }
}
