package io.defy.cdc.controller;

import io.defy.cdc.datasource.JdbcMetadata;
import io.defy.cdc.datasource.MongoDataSourceAdapter;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.web.bind.annotation.*;

import java.sql.*;
import java.util.*;

@RestController
@RequestMapping("/api/data-sources")
public class DataSourceController {
    private final JdbcTemplate jdbc;
    private final MongoDataSourceAdapter mongo = new MongoDataSourceAdapter();

    public DataSourceController(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    @GetMapping
    public List<Map<String, Object>> list() {
        return jdbc.queryForList("select id,name,type,host,port,database_name,username,created_at,updated_at from data_source order by id desc");
    }

    @PostMapping
    public Map<String, Object> create(@RequestBody Map<String, Object> body) {
        String type = type(body);
        jdbc.update("insert into data_source(name,type,host,port,database_name,username,password_ciphertext) values(?,?,?,?,?,?,?)",
                body.get("name"), type, body.get("host"), body.get("port"), body.get("databaseName"),
                body.getOrDefault("username", ""), body.getOrDefault("password", ""));
        return Collections.singletonMap("message", "created");
    }

    @PutMapping("/{id}")
    public Map<String, Object> update(@PathVariable long id, @RequestBody Map<String, Object> body) {
        String type = type(body);
        Map<String, Object> old = source(id);
        Object password = body.get("password");
        if (password == null || String.valueOf(password).trim().isEmpty()) password = old.get("password_ciphertext");
        jdbc.update("update data_source set name=?,type=?,host=?,port=?,database_name=?,username=?,password_ciphertext=? where id=?",
                body.get("name"), type, body.get("host"), body.get("port"), body.get("databaseName"),
                body.getOrDefault("username", ""), password, id);
        return Collections.singletonMap("message", "updated");
    }

    @org.springframework.transaction.annotation.Transactional
    @DeleteMapping("/{id}")
    public Map<String, Object> delete(@PathVariable long id) {
        // Serialize against FK inserts; an active child must roll back the whole operation.
        jdbc.queryForObject("select id from data_source where id=? for update", Long.class, id);
        jdbc.update("delete from sync_task where source_id=? and status in " + io.defy.cdc.service.TaskMutation.INACTIVE, id);
        if (!jdbc.queryForList("select id from sync_task where source_id=? for update", id).isEmpty())
            throw new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.CONFLICT, "该数据源存在活动或待核实任务，不能删除");
        jdbc.update("delete from data_source where id=?", id);
        return Collections.singletonMap("message", "deleted");
    }

    @PostMapping("/test")
    public Map<String, Object> test(@RequestBody Map<String, Object> body) {
        if ("MONGODB".equals(type(body))) return mongo.test(body);
        try (Connection ignored = connection(body)) { return result(true, "连接成功"); }
        catch (Exception e) { return result(false, safeMessage(e)); }
    }

    @GetMapping("/{id}/tables")
    public List<Map<String, Object>> tables(@PathVariable long id) {
        Map<String, Object> source = source(id);
        String type = type(source);
        if ("MONGODB".equals(type)) return mongo.collections(source);
        try (Connection connection = connection(source)) { return JdbcMetadata.tables(connection, type, database(source)); }
        catch (Exception e) { throw new RuntimeException(e); }
    }

    @GetMapping("/{id}/tables/{table}/schema")
    public Map<String, Object> schema(@PathVariable long id, @PathVariable String table, @RequestParam(required = false) String schema) {
        Map<String, Object> source = source(id);
        String type = type(source);
        if ("MONGODB".equals(type)) return mongo.schema(source, table);
        try (Connection connection = connection(source)) { return JdbcMetadata.schema(connection, type, database(source), table, schema); }
        catch (Exception e) { throw new RuntimeException(e); }
    }

    private Map<String, Object> source(long id) { return jdbc.queryForMap("select * from data_source where id=?", id); }

    private Connection connection(Map<String, Object> source) throws SQLException {
        String type = type(source);
        String scheme;
        if ("POSTGRESQL".equals(type)) scheme = "jdbc:postgresql://";
        else if ("MYSQL".equals(type)) scheme = "jdbc:mysql://";
        else throw new IllegalArgumentException("不支持的数据源类型: " + type);
        return DriverManager.getConnection(scheme + source.get("host") + ":" + source.get("port") + "/" + database(source),
                String.valueOf(source.get("username")), String.valueOf(source.getOrDefault("password_ciphertext", source.get("password"))));
    }

    private String type(Map<String, Object> source) {
        String type = String.valueOf(source.getOrDefault("type", "MYSQL")).toUpperCase(Locale.ROOT);
        if (!Arrays.asList("MYSQL", "POSTGRESQL", "MONGODB").contains(type)) throw new IllegalArgumentException("不支持的数据源类型: " + type);
        return type;
    }

    private String database(Map<String, Object> source) { Object value = source.containsKey("database_name") ? source.get("database_name") : source.get("databaseName"); return String.valueOf(value); }
    private Map<String, Object> result(boolean success, String message) { Map<String, Object> result = new LinkedHashMap<>(); result.put("success", success); result.put("message", message); return result; }
    private String safeMessage(Exception e) { String message = e.getMessage(); return message == null ? e.getClass().getSimpleName() : message.replaceAll("(?i)(password|passwd)=([^,& ]+)", "$1=***"); }
}
