package io.defy.cdc.flink;

import java.io.IOException;
import java.nio.file.*;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.*;
import org.springframework.core.env.Environment;

/** Private per-submission FLINK_CONF_DIR: never mutate the shared distribution or put state keys in argv. */
final class StateStorageConf implements AutoCloseable {
    private final Path dir;
    private StateStorageConf(Path dir) { this.dir = dir; }
    String directory() { return dir.toString(); }

    static StateStorageConf create(Environment env, Path source) throws IOException {
        String prefix = "flink.state-storage.";
        String ak = env.getProperty(prefix + "access-key", "");
        String sk = env.getProperty(prefix + "secret-key", "");
        if (ak.isEmpty() && sk.isEmpty()) return null;
        if (ak.trim().isEmpty() || sk.trim().isEmpty()) throw new IllegalArgumentException("状态存储 access-key 和 secret-key 必须同时配置");
        source = source.toAbsolutePath();
        // Flink 1.20 gives the legacy configuration precedence when both files exist.
        boolean legacy = Files.isRegularFile(source.resolve("flink-conf.yaml"));
        String name = legacy ? "flink-conf.yaml" : "config.yaml";
        Path original = source.resolve(name);
        Map<String,String> fields = new LinkedHashMap<>();
        fields.put("s3.access-key", ak); fields.put("s3.secret-key", sk);
        String endpoint = env.getProperty(prefix + "endpoint", "");
        if (!endpoint.isEmpty()) fields.put("s3.endpoint", endpoint);
        fields.put("s3.path.style.access", env.getProperty(prefix + "path-style-access", "true"));
        StateStorageConf overlay = new StateStorageConf(Files.createTempDirectory("cdc-flink-conf-", PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------"))));
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(source)) {
            for (Path entry : entries) if (!entry.equals(original)) Files.createSymbolicLink(overlay.dir.resolve(entry.getFileName()), entry);
            Path target = overlay.dir.resolve(name);
            Files.createFile(target, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
            Files.write(target, Files.readAllBytes(original));
            StringBuilder extra = new StringBuilder("\n");
            for (Map.Entry<String,String> field : fields.entrySet()) {
                String value = field.getValue();
                if (value.contains("\n") || value.contains("\r") || (legacy && value.contains("#"))) throw new IllegalArgumentException("状态存储值包含配置格式不支持的字符");
                extra.append(field.getKey()).append(": ").append(legacy ? value : "'" + value.replace("'", "''") + "'").append('\n');
            }
            Files.write(target, extra.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8), StandardOpenOption.APPEND);
            return overlay;
        } catch (IOException | RuntimeException ex) { overlay.close(); throw ex; }
    }
    public void close() throws IOException {
        try (DirectoryStream<Path> entries = Files.newDirectoryStream(dir)) { for (Path p : entries) Files.delete(p); }
        Files.delete(dir);
    }
}
