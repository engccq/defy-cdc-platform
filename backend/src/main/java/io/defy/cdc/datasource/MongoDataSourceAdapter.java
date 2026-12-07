package io.defy.cdc.datasource;

import com.mongodb.ConnectionString;
import com.mongodb.MongoClientSettings;
import com.mongodb.MongoCredential;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/** MongoDB-specific metadata operations. Mongo documents have a stable _id key; other fields are dynamic. */
public class MongoDataSourceAdapter {
    public Map<String, Object> test(Map<String, Object> source) {
        try (MongoClient client = client(source)) {
            database(client, source).runCommand(new Document("ping", 1));
            return result(true, "连接成功");
        } catch (Exception e) {
            return result(false, safeMessage(e));
        }
    }

    public List<Map<String, Object>> collections(Map<String, Object> source) {
        try (MongoClient client = client(source)) {
            List<Map<String, Object>> result = new ArrayList<>();
            for (String name : database(client, source).listCollectionNames()) {
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("name", name);
                result.add(item);
            }
            return result;
        }
    }

    public Map<String, Object> schema(Map<String, Object> source, String collectionName) {
        // Do not infer a schema from a sample document: MongoDB fields may differ per document.
        Map<String, Object> result = new LinkedHashMap<>();
        Map<String, Object> id = new LinkedHashMap<>();
        id.put("name", "_id");
        id.put("type", "document key");
        id.put("nullable", false);
        result.put("fields", Collections.singletonList(id));
        result.put("primaryKeys", Collections.singletonList("_id"));
        return result;
    }

    private MongoClient client(Map<String, Object> source) {
        String host = String.valueOf(value(source, "host"));
        int port = Integer.parseInt(String.valueOf(value(source, "port")));
        String username = stringValue(source, "username");
        String password = stringValue(source, "password");
        MongoClientSettings.Builder settings = MongoClientSettings.builder()
                .applyToClusterSettings(b -> b.hosts(Collections.singletonList(new com.mongodb.ServerAddress(host, port)))
                        .serverSelectionTimeout(5, TimeUnit.SECONDS))
                .applyToSocketSettings(b -> b.connectTimeout(3, TimeUnit.SECONDS)
                        .readTimeout(5, TimeUnit.SECONDS));
        if (!username.isEmpty() || !password.isEmpty()) {
            settings.credential(MongoCredential.createCredential(username, "admin", password.toCharArray()));
        }
        return MongoClients.create(settings.build());
    }

    private MongoDatabase database(MongoClient client, Map<String, Object> source) {
        return client.getDatabase(String.valueOf(value(source, "databaseName")));
    }

    private Object value(Map<String, Object> source, String key) {
        Object value = source.get(key);
        if (value == null && "databaseName".equals(key)) value = source.get("database_name");
        return value == null ? "" : value;
    }

    private String stringValue(Map<String, Object> source, String key) {
        Object value = source.get(key);
        if (value == null && "password".equals(key)) value = source.get("password_ciphertext");
        return value == null ? "" : String.valueOf(value);
    }

    private Map<String, Object> result(boolean success, String message) {
        Map<String, Object> result = new LinkedHashMap<>();
        result.put("success", success);
        result.put("message", message);
        return result;
    }

    private String safeMessage(Exception e) {
        String message = e.getMessage();
        return message == null ? e.getClass().getSimpleName() : message.replaceAll("(?i)(password|passwd)=([^,& ]+)", "$1=***");
    }
}
