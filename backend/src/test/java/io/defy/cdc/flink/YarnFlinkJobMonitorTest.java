package io.defy.cdc.flink;

import org.junit.jupiter.api.Test;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.test.web.client.MockRestServiceServer;
import org.springframework.web.client.RestTemplate;

import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.Mockito.*;
import static org.springframework.test.web.client.match.MockRestRequestMatchers.requestTo;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withStatus;
import static org.springframework.test.web.client.response.MockRestResponseCreators.withSuccess;

class YarnFlinkJobMonitorTest {
    private final Environment env = mock(Environment.class);
    private final RestTemplate rest = new RestTemplate();
    private final MockRestServiceServer server = MockRestServiceServer.createServer(rest);
    private final YarnFlinkJobMonitor monitor = new YarnFlinkJobMonitor(env, rest);

    private static String report(String state, String finalState, String trackingUrl) {
        return "Application-Id : application_1_1\n"
                + "Application-Name : cdc-task\n"
                + "Queue : cdc\n"
                + "State : " + state + "\n"
                + "Final-State : " + finalState + "\n"
                + (trackingUrl == null ? "" : "Tracking-URL: " + trackingUrl + "\n")
                + "RPC Port: 34617\n";
    }

    @Test void acceptedApplicationOnlyMapsContainerState() {
        YarnFlinkJobMonitor.Observation observation = monitor.observe("application_1_1", report("ACCEPTED", "UNDEFINED", null));
        assertEquals("SUBMITTING", observation.getPlatformStatus());
        assertEquals("ACCEPTED", observation.toDetail().get("yarn_state"));
        assertEquals("UNKNOWN", observation.toDetail().get("yarn_flink_job_state"));
        assertEquals(false, observation.toDetail().get("yarn_flink_rest_reachable"));
        server.verify();
    }

    @Test void readsInnerJobFromReportedTrackingUrl() {
        server.expect(requestTo("http://rm:8088/proxy/application_1_1/jobs/overview"))
                .andRespond(withSuccess("{\"jobs\":[{\"jid\":\"inner-1\",\"state\":\"RUNNING\",\"start-time\":1}]}", MediaType.APPLICATION_JSON));
        YarnFlinkJobMonitor.Observation observation = monitor.observe("application_1_1", report("RUNNING", "UNDEFINED", "http://rm:8088/proxy/application_1_1/"));
        server.verify();
        assertEquals("RUNNING", observation.getPlatformStatus());
        assertEquals("RUNNING", observation.toDetail().get("yarn_state"));
        assertEquals("inner-1", observation.toDetail().get("yarn_flink_job_id"));
        assertEquals("RUNNING", observation.toDetail().get("yarn_flink_job_state"));
        assertEquals("http://rm:8088/proxy/application_1_1", observation.toDetail().get("yarn_flink_rest_url"));
        assertEquals(true, observation.toDetail().get("yarn_flink_rest_reachable"));
        assertNull(observation.getLastError());
    }

    @Test void unreachableJobManagerIsNotReportedAsRunningJob() {
        server.expect(requestTo("http://rm:8088/proxy/application_1_1/jobs/overview"))
                .andRespond(withStatus(HttpStatus.INTERNAL_SERVER_ERROR));
        YarnFlinkJobMonitor.Observation observation = monitor.observe("application_1_1", report("RUNNING", "UNDEFINED", "http://rm:8088/proxy/application_1_1"));
        server.verify();
        assertEquals("RUNNING", observation.getPlatformStatus());
        assertEquals("UNREACHABLE", observation.toDetail().get("yarn_flink_job_state"));
        assertEquals(false, observation.toDetail().get("yarn_flink_rest_reachable"));
        assertNull(observation.getLastError());
    }

    @Test void missingRestAddressLeavesInnerJobUnknown() {
        when(env.getProperty("flink.yarn-rest-url", "")).thenReturn("");
        YarnFlinkJobMonitor.Observation observation = monitor.observe("application_1_1", report("RUNNING", "UNDEFINED", null));
        server.verify();
        assertEquals("RUNNING", observation.getPlatformStatus());
        assertEquals("UNKNOWN", observation.toDetail().get("yarn_flink_job_state"));
        assertNull(observation.toDetail().get("yarn_flink_job_id"));
    }

    @Test void usesConfiguredRestUrlWithApplicationIdPlaceholder() {
        when(env.getProperty("flink.yarn-rest-url", "")).thenReturn("http://jobmanager.internal:8081/{applicationId}");
        server.expect(requestTo("http://jobmanager.internal:8081/application_1_1/jobs/overview"))
                .andRespond(withSuccess("{\"jobs\":[{\"jid\":\"inner-1\",\"state\":\"RUNNING\",\"start-time\":1}]}", MediaType.APPLICATION_JSON));
        YarnFlinkJobMonitor.Observation observation = monitor.observe("application_1_1", report("RUNNING", "UNDEFINED", null));
        server.verify();
        assertEquals("RUNNING", observation.toDetail().get("yarn_flink_job_state"));
    }

    @Test void untrustedTrackingUrlHostIsIgnored() {
        when(env.getProperty("flink.yarn-rest-allowed-hosts", "")).thenReturn(".internal");
        YarnFlinkJobMonitor.Observation observation = monitor.observe("application_1_1", report("RUNNING", "UNDEFINED", "http://evil.example.com/proxy/application_1_1"));
        server.verify();
        assertEquals("RUNNING", observation.getPlatformStatus());
        assertEquals("UNKNOWN", observation.toDetail().get("yarn_flink_job_state"));
        assertNull(observation.toDetail().get("yarn_flink_rest_url"));
    }

    @Test void innerJobFailureIsDiagnosedButTheContainerOwnsTheStatus() {
        server.expect(requestTo("http://rm:8088/proxy/application_1_1/jobs/overview"))
                .andRespond(withSuccess("{\"jobs\":[{\"jid\":\"inner-1\",\"state\":\"FAILED\",\"start-time\":1},{\"jid\":\"inner-0\",\"state\":\"CANCELED\",\"start-time\":0}]}", MediaType.APPLICATION_JSON));
        YarnFlinkJobMonitor.Observation observation = monitor.observe("application_1_1", report("RUNNING", "UNDEFINED", "http://rm:8088/proxy/application_1_1"));
        server.verify();
        assertEquals("RUNNING", observation.getPlatformStatus());
        assertEquals("inner-1", observation.toDetail().get("yarn_flink_job_id"));
        assertEquals("FAILED", observation.toDetail().get("yarn_flink_job_state"));
        assertNotNull(observation.getLastError());
        assertTrue(observation.getLastError().contains("inner-1"));
    }

    @Test void runningApplicationWithoutInnerJobIsNotFoundNotEmpty() {
        server.expect(requestTo("http://rm:8088/proxy/application_1_1/jobs/overview"))
                .andRespond(withSuccess("{\"jobs\":[]}", MediaType.APPLICATION_JSON));
        YarnFlinkJobMonitor.Observation observation = monitor.observe("application_1_1", report("RUNNING", "UNDEFINED", "http://rm:8088/proxy/application_1_1"));
        server.verify();
        assertEquals("RUNNING", observation.getPlatformStatus());
        assertEquals("NOT_FOUND", observation.toDetail().get("yarn_flink_job_state"));
        assertNull(observation.getLastError());
    }

    @Test void finishedApplicationUsesFinalState() {
        assertEquals("FINISHED", monitor.observe("application_1_1", report("FINISHED", "SUCCEEDED", null)).getPlatformStatus());
        assertEquals("FINISHED", monitor.observe("application_1_1", report("FINISHED", "UNDEFINED", null)).getPlatformStatus());
        YarnFlinkJobMonitor.Observation failed = monitor.observe("application_1_1", report("FINISHED", "FAILED", null));
        assertEquals("FAILED", failed.getPlatformStatus());
        assertNotNull(failed.getLastError());
        assertEquals("CANCELED", monitor.observe("application_1_1", report("FINISHED", "KILLED", null)).getPlatformStatus());
        assertEquals("KILLED", monitor.observe("application_1_1", report("FINISHED", "KILLED", null)).toDetail().get("yarn_final_state"));
        assertEquals("CANCELED", monitor.observe("application_1_1", report("KILLED", "KILLED", null)).getPlatformStatus());
        assertEquals("STOPPING", monitor.observe("application_1_1", report("KILLING", "UNDEFINED", null)).getPlatformStatus());
        assertEquals("FAILED", monitor.observe("application_1_1", report("FAILED", "UNDEFINED", null)).getPlatformStatus());
        server.verify();
    }

    @Test void unusableReportPreservesTheLastConfirmedState() {
        YarnFlinkJobMonitor.Observation observation = monitor.observe("application_1_1", "Application report not found.");
        assertNull(observation.getPlatformStatus());
        assertEquals("UNKNOWN", observation.toDetail().get("yarn_state"));
        assertEquals("UNKNOWN", observation.toDetail().get("yarn_flink_job_state"));
        server.verify();
    }
}
