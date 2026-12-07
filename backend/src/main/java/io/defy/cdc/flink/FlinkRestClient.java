package io.defy.cdc.flink;

import io.defy.cdc.restore.RestorePlan;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.io.FileSystemResource;
import org.springframework.http.*;
import org.springframework.http.client.HttpComponentsClientHttpRequestFactory;
import org.springframework.stereotype.Component;
import org.springframework.util.LinkedMultiValueMap;
import org.springframework.util.MultiValueMap;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestTemplate;
import java.io.File;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@Component
public class FlinkRestClient {
    private final RestTemplate rest;

    public FlinkRestClient() {
        HttpComponentsClientHttpRequestFactory factory = new HttpComponentsClientHttpRequestFactory();
        factory.setConnectTimeout((int) TimeUnit.SECONDS.toMillis(10));
        factory.setConnectionRequestTimeout((int) TimeUnit.SECONDS.toMillis(10));
        factory.setReadTimeout((int) TimeUnit.MINUTES.toMillis(2));
        this.rest = new RestTemplate(factory);
    }
    @Value("${flink.rest-url}") private String baseUrl;

    public Map uploadJar(File jar) {
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.MULTIPART_FORM_DATA);
        MultiValueMap<String, Object> body = new LinkedMultiValueMap<>();
        body.add("jarfile", new FileSystemResource(jar));
        ResponseEntity<Map> response = rest.postForEntity(baseUrl + "/jars/upload", new HttpEntity<>(body, headers), Map.class);
        return response.getBody();
    }

    /**
     * Runs an uploaded jar. Flink 1.20 honours {@code jobId} via PIPELINE_FIXED_JOB_ID, so a caller can pin the
     * remote identity before submitting and verify the answer afterwards.
     */
    public Map run(String jarId, String entryClass, String[] args, String jobId) {
        return run(jarId, entryClass, args, jobId, RestorePlan.coldStart());
    }

    /** Submits without pinning a job id: Flink assigns one (the pre-identity behaviour). */
    public Map run(String jarId, String entryClass, String[] args, RestorePlan restore) {
        return run(jarId, entryClass, args, null, restore);
    }

    public Map run(String jarId, String entryClass, String[] args, String jobId, RestorePlan restore) {
        HttpHeaders headers = new HttpHeaders(); headers.setContentType(MediaType.APPLICATION_JSON);
        return rest.postForObject(baseUrl + "/jars/" + jarId + "/run",
                new HttpEntity<>(runRequestBody(entryClass, args, jobId, restore), headers), Map.class);
    }

    /**
     * Jar run body. A restore path travels as {@code savepointPath}/{@code allowNonRestoredState}; the CLI's
     * {@code -s} does not exist here and putting it in program args would silently start from scratch.
     */
    public static String runRequestBody(String entryClass, String[] args, String jobId, RestorePlan restore) {
        StringBuilder json = new StringBuilder("{\"entryClass\":\"").append(escape(entryClass)).append('"');
        if (jobId != null && !jobId.trim().isEmpty()) json.append(",\"jobId\":\"").append(escape(jobId)).append('"');
        json.append(",\"programArgsList\":[");
        for (int i = 0; i < args.length; i++) {
            if (i > 0) json.append(',');
            json.append('"').append(escape(args[i])).append('"');
        }
        json.append(']');
        for (Map.Entry<String, Object> field : restore.flinkRestRunFields().entrySet()) {
            Object value = field.getValue();
            json.append(",\"").append(field.getKey()).append("\":");
            if (value instanceof Boolean) json.append(value);
            else json.append('"').append(escape(String.valueOf(value))).append('"');
        }
        return json.append('}').toString();
    }

    /** Reads checkpoints from the currently reachable JobManager. No History Server is consulted. */
    public Map checkpoints(String jobId) {
        return rest.getForObject(baseUrl.replaceAll("/+$", "") + "/jobs/" + jobId + "/checkpoints", Map.class);
    }

    public Map status(String jobId) { return rest.getForObject(baseUrl + "/jobs/" + jobId, Map.class); }

    /**
     * Looks up one job id. Returns null only when Flink itself reports the job as unknown; any other failure
     * (proxy 404, timeout, auth) is rethrown so callers never mistake an unreachable cluster for an absent job.
     */
    public Map find(String jobId) {
        try {
            return status(jobId);
        } catch (HttpClientErrorException.NotFound e) {
            if (isJobNotFound(e, jobId)) return null;
            throw e;
        }
    }

    public static boolean isJobNotFound(HttpClientErrorException.NotFound e, String jobId) {
        // A missing route behind a proxy returns 404 too; only the JobNotFound message proves absence.
        return e.getResponseBodyAsString().contains("JobNotFoundException: Could not find Flink job (" + jobId + ")");
    }

    public void cancel(String jobId) {
        try {
            rest.exchange(baseUrl + "/jobs/{jobId}?mode=cancel", HttpMethod.PATCH, HttpEntity.EMPTY, Void.class, jobId);
        } catch (HttpClientErrorException.NotFound e) {
            // After a cluster restart the local task can outlive its Flink job.
            // Do not treat a missing REST route (e.g. a proxy 404) as a stopped job.
            if (!isJobNotFound(e, jobId)) throw e;
        }
    }
    public String overview() { return rest.getForObject(baseUrl + "/overview", String.class); }
    private static String escape(String value) { return value == null ? "" : value.replace("\\", "\\\\").replace("\"", "\\\""); }
}
