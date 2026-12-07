package io.defy.cdc.job;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.Test;
import static org.junit.Assert.*;

public class CdcJobMainTest {
    @Test public void missingAndZeroDisableEvenAnInheritedInterval() {
        for (String[] args : new String[][]{{}, {"--checkpoint-interval", "0"}}) {
            StreamExecutionEnvironment stream = StreamExecutionEnvironment.getExecutionEnvironment();
            stream.enableCheckpointing(30000);
            CdcJobMain.configureCheckpointing(stream, new CdcJobMain.Arguments(args));
            assertFalse(stream.getCheckpointConfig().isCheckpointingEnabled());
        }
    }

    @Test public void positiveIntervalEnablesCheckpointSettings() {
        StreamExecutionEnvironment stream = StreamExecutionEnvironment.getExecutionEnvironment();
        CdcJobMain.configureCheckpointing(stream, new CdcJobMain.Arguments(new String[]{
                "--checkpoint-interval", "5000", "--checkpoint-min-pause", "123 ms"}));
        assertEquals(5000, stream.getCheckpointConfig().getCheckpointInterval());
        assertEquals(123, stream.getCheckpointConfig().getMinPauseBetweenCheckpoints());
    }
}
