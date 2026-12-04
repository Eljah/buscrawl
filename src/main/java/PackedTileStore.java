import java.io.*;
import java.nio.file.*;
import java.util.*;
import java.util.zip.*;

/** Immutable archives; bounded open ZIP indexes, never full-directory scans per request. */
final class PackedTileStore {
    private static final Map<Path, ZipFile> OPEN = new LinkedHashMap<>(16, .75f, true);
    static synchronized byte[] read(Path root, String suffix) throws IOException {
        String[] parts = suffix.split("/");
        String archive, entry;
        if (suffix.contains("..") || suffix.contains("\\") || !suffix.endsWith(".png")) return null;
        if (parts.length == 7 && parts[0].equals("accessibility-v4-render-cache")
                && parts[1].matches("[a-zA-Z0-9_-]+") && parts[2].matches("[0-9]{4}-[0-9]{2}-[0-9]{2}-[0-9]{4}")) {
            archive = parts[0] + "/" + parts[1] + "/" + parts[2].substring(0, 10) + ".zip";
            entry = String.join("/", Arrays.copyOfRange(parts, 2, parts.length));
        } else if (parts.length == 10 && parts[0].equals("accessibility-aggregates")
                && parts[1].matches("[a-zA-Z0-9_-]+") && parts[2].matches("month|year")
                && parts[3].matches("[0-9]{4}(-[0-9]{2})?")) {
            archive = String.join("/", Arrays.copyOfRange(parts, 0, 4)) + ".zip";
            entry = String.join("/", Arrays.copyOfRange(parts, 4, parts.length));
        } else return null;
        Path path = root.resolve(".packed").resolve(archive).toAbsolutePath().normalize();
        ZipFile zip = OPEN.get(path);
        if (zip == null) {
            if (!Files.isRegularFile(path)) return null;
            zip = new ZipFile(path.toFile()); OPEN.put(path, zip);
            if (OPEN.size() > 16) {
                Path oldest = OPEN.keySet().iterator().next(); OPEN.remove(oldest).close();
            }
        }
        ZipEntry item = zip.getEntry(entry);
        if (item == null) return null;
        if (item.getSize() < 0 || item.getSize() > 16 * 1024 * 1024) throw new IOException("Invalid packed tile size");
        try (InputStream input = zip.getInputStream(item)) { return input.readAllBytes(); }
    }
    static synchronized void closeAll() throws IOException {
        for (ZipFile zip : OPEN.values()) zip.close(); OPEN.clear();
    }
}
