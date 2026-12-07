package io.defy.cdc.controller;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

/** Lightweight application health endpoint; detailed readiness is exposed by Spring Boot Actuator. */
@RestController
public class HealthController {
    private final JdbcTemplate jdbc;

    public HealthController(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    @GetMapping("/api/health")
    public Map<String, String> health() {
        Map<String, String> result = new LinkedHashMap<>();
        try {
            jdbc.queryForObject("select 1", Integer.class);
            result.put("status", "UP");
        } catch (Exception e) {
            result.put("status", "DOWN");
        }
        return result;
    }
}
