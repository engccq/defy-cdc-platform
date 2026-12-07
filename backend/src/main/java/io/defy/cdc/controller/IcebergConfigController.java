package io.defy.cdc.controller;

import org.springframework.http.HttpStatus;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;
import org.springframework.jdbc.support.KeyHolder;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.*;

@RestController
public class IcebergConfigController {
    private final JdbcTemplate jdbc;
    public IcebergConfigController(JdbcTemplate jdbc) { this.jdbc = jdbc; }

    /** Legacy single-connection endpoint. */
    @GetMapping("/api/iceberg-config")
    public Map<String,Object> get() {
        Map<String,Object> row = publicConnection(find(1L));
        Map<String,Object> stored = find(1L);
        row.put("kodo_access_key", mask(stored.get("kodo_access_key")));
        row.put("kodo_secret_key", mask(stored.get("kodo_secret_key")));
        return row;
    }

    /** Legacy single-connection update endpoint. */
    @PutMapping("/api/iceberg-config")
    public Map<String,Object> save(@RequestBody Map<String,Object> body) {
        updateConnection(1L, body);
        return get();
    }

    @GetMapping("/api/iceberg-connections")
    public List<Map<String,Object>> list() {
        return jdbc.queryForList("select id,name,region,hive_metastore_uri,warehouse,kodo_endpoint,path_style_access,use_ssl,default_database,updated_at from iceberg_config order by id");
    }

    @PostMapping("/api/iceberg-connections")
    public Map<String,Object> create(@RequestBody Map<String,Object> body) {
        require(body, "name"); require(body, "hiveMetastoreUri"); require(body, "warehouse");
        require(body, "kodoEndpoint"); require(body, "kodoAccessKey"); require(body, "kodoSecretKey");
        KeyHolder keys = new GeneratedKeyHolder();
        jdbc.update(connection -> {
            java.sql.PreparedStatement statement = connection.prepareStatement(
                    "insert into iceberg_config(name,region,hive_metastore_uri,warehouse,kodo_endpoint,kodo_access_key,kodo_secret_key,path_style_access,use_ssl,default_database) values(?,?,?,?,?,?,?,?,?,?)",
                    java.sql.Statement.RETURN_GENERATED_KEYS);
            statement.setObject(1, body.get("name")); statement.setObject(2, value(body, "region", "cn-east-1"));
            statement.setObject(3, body.get("hiveMetastoreUri")); statement.setObject(4, body.get("warehouse"));
            statement.setObject(5, body.get("kodoEndpoint")); statement.setObject(6, body.get("kodoAccessKey")); statement.setObject(7, body.get("kodoSecretKey"));
            statement.setObject(8, bool(body, "pathStyleAccess", true)); statement.setObject(9, bool(body, "useSsl", false)); statement.setObject(10, value(body, "defaultDatabase", "ods"));
            return statement;
        }, keys);
        Number id = keys.getKey();
        if (id == null) throw new IllegalStateException("无法获取新建 Iceberg 连接的 ID");
        return publicConnection(find(id.longValue()));
    }

    @PutMapping("/api/iceberg-connections/{id}")
    public Map<String,Object> update(@PathVariable long id, @RequestBody Map<String,Object> body) {
        find(id);
        updateConnection(id, body);
        return publicConnection(find(id));
    }

    @DeleteMapping("/api/iceberg-connections/{id}")
    public Map<String,Object> delete(@PathVariable long id) {
        if (id == 1) throw new ResponseStatusException(HttpStatus.CONFLICT, "默认连接不能删除");
        find(id);
        Integer references = jdbc.queryForObject("select count(*) from sync_task where iceberg_config_id=?", Integer.class, id);
        if (references != null && references > 0) throw new ResponseStatusException(HttpStatus.CONFLICT, "连接仍被任务引用");
        jdbc.update("delete from iceberg_config where id=?", id);
        return Collections.singletonMap("message", "deleted");
    }

    private void updateConnection(long id, Map<String,Object> body) {
        Map<String,Object> old = find(id);
        jdbc.update("update iceberg_config set name=?,region=?,hive_metastore_uri=?,warehouse=?,kodo_endpoint=?,kodo_access_key=?,kodo_secret_key=?,path_style_access=?,use_ssl=?,default_database=? where id=?",
                keep(body, "name", old.get("name")), keep(body, "region", old.get("region")),
                keep(body, "hiveMetastoreUri", old.get("hive_metastore_uri")), keep(body, "warehouse", old.get("warehouse")),
                keep(body, "kodoEndpoint", old.get("kodo_endpoint")), secret(body, "kodoAccessKey", old.get("kodo_access_key")),
                secret(body, "kodoSecretKey", old.get("kodo_secret_key")), keep(body, "pathStyleAccess", old.get("path_style_access")),
                keep(body, "useSsl", old.get("use_ssl")), keep(body, "defaultDatabase", old.get("default_database")), id);
    }

    private Map<String,Object> find(long id) {
        try { return jdbc.queryForMap("select * from iceberg_config where id=?", id); }
        catch (Exception e) { throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Iceberg 连接不存在: " + id); }
    }
    private Map<String,Object> publicConnection(Map<String,Object> row) {
        Map<String,Object> out = new LinkedHashMap<>();
        String[] fields = {"id", "name", "region", "hive_metastore_uri", "warehouse", "kodo_endpoint", "path_style_access", "use_ssl", "default_database", "updated_at"};
        for (String field : fields) if (row.containsKey(field)) out.put(field, row.get(field));
        return out;
    }
    private Object keep(Map<String,Object> body, String key, Object old) {
        Object value = body.get(key);
        return value == null || (value instanceof String && ((String) value).trim().isEmpty()) ? old : value;
    }
    private String mask(Object value) {
        if (value == null) return "";
        String s = String.valueOf(value);
        return s.length() <= 6 ? "******" : s.substring(0, 3) + "******" + s.substring(s.length() - 3);
    }
    private Object secret(Map<String,Object> body, String key, Object old) {
        Object value = body.get(key);
        return value == null || String.valueOf(value).trim().isEmpty() || String.valueOf(value).contains("****") ? old : value;
    }
    private Object value(Map<String,Object> body, String key, Object fallback) { return keep(body, key, fallback); }
    private boolean bool(Map<String,Object> body, String key, boolean fallback) { Object v = body.get(key); return v == null ? fallback : Boolean.parseBoolean(String.valueOf(v)); }
    private void require(Map<String,Object> body, String key) { if (body.get(key) == null || String.valueOf(body.get(key)).trim().isEmpty()) throw new ResponseStatusException(HttpStatus.BAD_REQUEST, key + " 不能为空"); }
}
