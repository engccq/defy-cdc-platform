package io.defy.cdc.flink;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.http.MediaType;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestTemplate;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.*;
import static org.junit.jupiter.api.Assertions.*;

class FlinkCheckpointsTest {
    final FlinkRestClient client = new FlinkRestClient();
    final MockRestServiceServer server = MockRestServiceServer.bindTo((RestTemplate)ReflectionTestUtils.getField(client,"rest")).build();
    @BeforeEach void configure() {
        ReflectionTestUtils.setField(client,"baseUrl","http://session");
    }
    @Test void readsCheckpointsFromLiveJobManagerOnly() {
        server.expect(requestTo("http://session/jobs/abc/checkpoints"))
                .andRespond(withSuccess("{\"counts\":{\"completed\":1}}",MediaType.APPLICATION_JSON));
        assertEquals(1, ((java.util.Map) client.checkpoints("abc").get("counts")).get("completed")); server.verify();
    }
}
