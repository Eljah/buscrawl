import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.spark.sql.SparkSession;
import javax.imageio.ImageIO;
import java.io.*;
import java.nio.channels.FileChannel;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.zip.*;

/** Finite archive run: all dates for one origin, final bitmaps, then the next origin. */
public final class BusAccessibilityAverageJob {
    static final ObjectMapper JSON = new ObjectMapper();
    static final Path ROOT = Path.of(System.getenv().getOrDefault("BUS_AVERAGE_ROOT",
            "/home/eljah/data/buscrawl/accessibility-averages"));
    static final long RESERVE = Long.parseLong(System.getenv().getOrDefault("BUS_AVERAGE_RESERVE_BYTES", "21474836480"));
    static final Path APP = Path.of("/home/eljah/apps/buscrawl");

    public static void main(String[] args) throws Exception {
        ImageIO.setUseCache(false);
        Files.createDirectories(ROOT);
        try (FileChannel channel = FileChannel.open(ROOT.resolve("job.lock"), StandardOpenOption.CREATE, StandardOpenOption.WRITE);
             java.nio.channels.FileLock lock = channel.tryLock()) {
            if (lock == null) throw new IllegalStateException("Average job already running");
            try {
                run(args.length > 0 && args[0].equals("catalog"));
            } catch (Exception error) {
                if (!String.valueOf(error.getMessage()).startsWith("Disk reserve reached"))
                    atomicJson(ROOT.resolve("status.json"), Map.of("status", "failed", "error", error.toString(), "updatedAt", Instant.now().toString()));
                throw error;
            }
        }
    }

    @SuppressWarnings("unchecked")
    static void run(boolean catalogOnly) throws Exception {
        List<Map<String, Object>> origins = BusDashboardServer.archiveOriginCatalog();
        // Start with the familiar, well-observed origin for progress/performance validation.
        origins.sort(Comparator.comparing(o -> !((List<?>) o.get("stopIds")).contains("12078")));
        atomicJson(ROOT.resolve("catalog.json"), Map.of("origins", origins, "dayTypes", List.of("weekday", "weekend"),
                "bucketMinutes", 15, "maxMinutes", 800, "originDefinition", "same-name clusters within 180m"));
        if (catalogOnly) return;
        Path sourcesFile = ROOT.resolve("sources.json");
        if (!Files.isRegularFile(sourcesFile)) throw new IllegalStateException("Run source preparation first: " + sourcesFile);
        Map<String, String> sources = JSON.readValue(sourcesFile.toFile(), new TypeReference<Map<String, String>>() {});
        if (sources.isEmpty()) throw new IllegalStateException("No source dates");
        List<String> dates = new ArrayList<>(sources.keySet()); Collections.sort(dates);
        String selection = System.getenv().getOrDefault("BUS_AVERAGE_ORIGINS", "");
        if (!selection.isBlank()) origins.removeIf(o -> !Arrays.asList(selection.split(",")).contains(o.get("slug")));
        Path walk = APP.resolve("dashboard-cache/accessibility-walk-cache-primitive.bin.gz");
        Path render = APP.resolve("dashboard-cache/accessibility-render-cache-z11.bin.gz");
        String fingerprint = "v1|" + Files.size(walk) + "|" + Files.getLastModifiedTime(walk) + "|"
                + Files.size(render) + "|" + Files.getLastModifiedTime(render) + "|" + sources;
        // A digest keeps the checkpoint independent of the number of input dates.
        fingerprint = java.util.Base64.getEncoder().encodeToString(java.security.MessageDigest.getInstance("SHA-256")
                .digest(fingerprint.getBytes(java.nio.charset.StandardCharsets.UTF_8)));
        ensureSpace(1024L * 1024 * 1024);
        BusAccessibilityMapCacheJob.ArchiveGeometry geometry = new BusAccessibilityMapCacheJob.ArchiveGeometry(walk, render);
        long accumulatorBound = 192L * (12L * geometry.segmentCount() + 65536);
        atomicJson(ROOT.resolve("capacity.json"), Map.of("origins", origins.size(), "dates", dates.size(),
                "segments", geometry.segmentCount(), "tilesPerSnapshot", geometry.tileCount(),
                "accumulatorUncompressedUpperBytes", accumulatorBound, "reserveBytes", RESERVE,
                "freeBytes", Files.getFileStore(ROOT).getUsableSpace()));
        SparkSession spark = SparkSession.builder().appName("BusAccessibilityAverageJob").master("local[2]")
                .config("spark.local.dir", ROOT.resolve("spark").toString())
                .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        try {
            BusTransferPotentialJob.ArchiveSearch search = new BusTransferPotentialJob.ArchiveSearch(
                    Path.of("/home/eljah/data/buscrawl/transfer-static-graph"), 2);
            for (Map<String, Object> origin : origins) {
                String slug = (String) origin.get("slug");
                Path done = ROOT.resolve(slug + ".json");
                if (Files.isRegularFile(done) && Files.isRegularFile(ROOT.resolve(slug + ".zip"))) {
                    Map<String, Object> old = JSON.readValue(done.toFile(), new TypeReference<Map<String, Object>>() {});
                    if (fingerprint.equals(old.get("fingerprint"))) {
                        cleanupState(ROOT.resolve("work").resolve(slug));
                        continue;
                    }
                    throw new IllegalStateException("Published source revision differs: " + slug);
                }
                ensureSpace(accumulatorBound + 1024L * 1024 * 1024);
                List<String> ids = (List<String>) origin.get("stopIds");
                Path stateDir = ROOT.resolve("work").resolve(slug);
                long started = System.currentTimeMillis();
                for (String day : dates) {
                    LocalDate date = LocalDate.parse(day);
                    String kind = date.getDayOfWeek().getValue() >= 6 ? "weekend" : "weekday";
                    Path marker = stateDir.resolve(day + ".done");
                    if (Files.isRegularFile(marker) && Files.readString(marker).equals(fingerprint)) continue;
                    status("calculating", slug, day, -1);
                    int events = search.loadDay(spark, Path.of(sources.get(day)), ZoneId.of("Europe/Moscow"));
                    if (events == 0) throw new IllegalStateException("No usable segment trips for " + day);
                    for (int bucket = 0; bucket < 96; bucket++) {
                        ensureSpace(64L * 1024 * 1024);
                        Path checkpoint = stateDir.resolve(kind + "-" + bucket + ".gz");
                        AccessibilityMeanAccumulator state = AccessibilityMeanAccumulator.load(checkpoint, geometry.segmentCount(), fingerprint);
                        if (state.dates.contains(day)) continue;
                        long tick = System.currentTimeMillis();
                        Map<String, Integer> times = search.bestTimes(ids, bucket * 900);
                        state.add(day, geometry.totalSeconds(times));
                        state.save(checkpoint);
                        status("calculating", slug, day, bucket * 15);
                        System.out.printf(Locale.ROOT, "AVERAGE origin=%s date=%s minute=%d destinations=%d seconds=%.3f checkpointBytes=%d%n",
                                slug, day, bucket * 15, times.size(), (System.currentTimeMillis()-tick)/1000.0, Files.size(checkpoint));
                    }
                    Files.writeString(marker, fingerprint);
                }
                status("rendering", slug, "", -1);
                Path temp = ROOT.resolve(slug + ".zip.tmp");
                List<Map<String, Object>> snapshots = new ArrayList<>();
                try (FileOutputStream file = new FileOutputStream(temp.toFile());
                     ZipOutputStream zip = new ZipOutputStream(new BufferedOutputStream(file))) {
                    for (String kind : List.of("weekday", "weekend")) for (int bucket = 0; bucket < 96; bucket++) {
                        ensureSpace(64L * 1024 * 1024);
                        AccessibilityMeanAccumulator state = AccessibilityMeanAccumulator.load(
                                stateDir.resolve(kind + "-" + bucket + ".gz"), geometry.segmentCount(), fingerprint);
                        Set<String> expected = new TreeSet<>();
                        for (String date : dates) {
                            boolean weekend = LocalDate.parse(date).getDayOfWeek().getValue() >= 6;
                            if (weekend == kind.equals("weekend")) expected.add(date);
                        }
                        if (!state.dates.equals(expected)) throw new IllegalStateException("Incomplete accumulator: " + slug + "/" + kind + "/" + bucket);
                        String time = String.format(Locale.ROOT, "%02d%02d", bucket / 4, bucket % 4 * 15);
                        geometry.writeTiles(zip, kind + "/" + time, state.minutes());
                        snapshots.add(Map.of("dayType", kind, "time", time, "sampleDays", state.dates.size()));
                    }
                    zip.finish(); zip.flush(); file.getFD().sync();
                }
                Files.move(temp, ROOT.resolve(slug + ".zip"), StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
                Map<String, Object> metadata = new LinkedHashMap<>(origin);
                metadata.put("fingerprint", fingerprint); metadata.put("snapshots", snapshots);
                metadata.put("dates", dates); metadata.put("completedAt", Instant.now().toString());
                metadata.put("elapsedSeconds", (System.currentTimeMillis()-started)/1000.0);
                metadata.put("bytes", Files.size(ROOT.resolve(slug + ".zip")));
                metadata.put("meanDefinition", "Mean of daily best transport+walk times on days when reachable; missing days are not zero");
                atomicJson(done, metadata);
                // Only this job's own checkpoint directory is removed, after durable publication.
                cleanupState(stateDir);
                System.out.println("AVERAGE origin complete " + slug + " bytes=" + metadata.get("bytes"));
            }
            status("complete", "", "", -1);
        } finally { spark.stop(); }
    }

    static void ensureSpace(long additional) throws IOException {
        long free = Files.getFileStore(ROOT).getUsableSpace();
        if (free < RESERVE + additional) {
            atomicJson(ROOT.resolve("status.json"), Map.of("status", "waiting-for-space", "freeBytes", free,
                    "requiredBytes", RESERVE + additional, "updatedAt", Instant.now().toString()));
            throw new IOException("Disk reserve reached; checkpoints retained. Free=" + free);
        }
    }

    static void cleanupState(Path directory) throws IOException {
        if (!directory.normalize().startsWith(ROOT.resolve("work").normalize()))
            throw new IOException("Checkpoint cleanup outside work directory");
        if (!Files.isDirectory(directory)) return;
        try (var files = Files.list(directory)) {
            for (Path file : (Iterable<Path>) files::iterator) Files.delete(file);
        }
        Files.delete(directory);
    }

    static void status(String status, String origin, String date, int minute) throws IOException {
        atomicJson(ROOT.resolve("status.json"), Map.of("status", status, "origin", origin, "date", date,
                "minute", minute, "updatedAt", Instant.now().toString()));
    }

    static void atomicJson(Path target, Object data) throws IOException {
        Files.createDirectories(target.getParent());
        Path temp = target.resolveSibling(target.getFileName() + ".tmp");
        JSON.writerWithDefaultPrettyPrinter().writeValue(temp.toFile(), data);
        Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    }
}
