import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.*;
import java.util.*;

/** Metadata-only progress, independent of the running calculation JVM. */
final class AccessibilityProgress {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static long refreshed;
    private static byte[] cached;
    static synchronized byte[] read(Path root) throws IOException {
        if (cached != null && System.currentTimeMillis() - refreshed < 15000) return cached;
        cached = JSON.writeValueAsBytes(calculate(root)); refreshed = System.currentTimeMillis(); return cached;
    }
    @SuppressWarnings("unchecked")
    static Map<String, Object> calculate(Path root) throws IOException {
        Map<String, Object> catalog = JSON.readValue(root.resolve("catalog.json").toFile(), Map.class);
        Map<String, Object> sources = JSON.readValue(root.resolve("sources.json").toFile(), Map.class);
        Map<String, Object> status = JSON.readValue(root.resolve("status.json").toFile(), Map.class);
        List<Map<String, Object>> origins = (List<Map<String, Object>>) catalog.get("origins");
        Set<String> names = new HashSet<>();
        try (DirectoryStream<Path> files = Files.newDirectoryStream(root)) {
            for (Path file : files) names.add(file.getFileName().toString());
        }
        int published = 0;
        String current = String.valueOf(status.getOrDefault("origin", "")), label = current;
        for (Map<String, Object> origin : origins) {
            String slug = String.valueOf(origin.get("slug"));
            if (names.contains(slug + ".json") && names.contains(slug + ".zip")) published++;
            if (slug.equals(current)) label = String.valueOf(origin.get("label"));
        }
        Set<String> done = new HashSet<>();
        if (current.matches("stop-[0-9]+")) {
            Path work = root.resolve("work").resolve(current);
            if (Files.isDirectory(work)) try (DirectoryStream<Path> files = Files.newDirectoryStream(work, "*.done")) {
                for (Path file : files) {
                    String day = file.getFileName().toString().replace(".done", "");
                    if (sources.containsKey(day)) done.add(day);
                }
            }
        }
        int total = sources.size() * 96, completed = done.size() * 96;
        String day = String.valueOf(status.getOrDefault("date", ""));
        int minute = ((Number) status.getOrDefault("minute", -1)).intValue();
        if (sources.containsKey(day) && !done.contains(day) && minute >= 0) completed += Math.min(96, minute / 15 + 1);
        if (names.contains(current + ".json") && names.contains(current + ".zip")) completed = total;
        Map<String, Object> result = new LinkedHashMap<>(status);
        result.put("originLabel", label); result.put("totalOrigins", origins.size()); result.put("publishedOrigins", published);
        result.put("publishedPercent", origins.isEmpty() ? 0 : 100.0 * published / origins.size());
        result.put("completedSlices", completed); result.put("totalSlices", total);
        result.put("currentPercent", total == 0 ? 0 : Math.min(100.0, 100.0 * completed / total));
        result.put("completedDays", done.size()); result.put("totalDays", sources.size()); return result;
    }
}
