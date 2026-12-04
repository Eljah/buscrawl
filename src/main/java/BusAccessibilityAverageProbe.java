import org.apache.spark.sql.SparkSession;
import java.nio.file.*;
import java.time.*;
import java.util.*;
import java.util.zip.*;

/** Small read-only source benchmark, isolated from published average maps. */
public class BusAccessibilityAverageProbe {
    public static void main(String[] args) throws Exception {
        Path root = BusAccessibilityAverageJob.ROOT.resolve("probe");
        Files.createDirectories(root);
        SparkSession spark = SparkSession.builder().appName("AverageAccessibilityProbe").master("local[2]")
                .config("spark.local.dir", root.resolve("spark").toString()).config("spark.sql.session.timeZone", "UTC").getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        try {
            long start = System.nanoTime();
            var search = new BusTransferPotentialJob.ArchiveSearch(Path.of("/home/eljah/data/buscrawl/transfer-static-graph"), 2);
            int rows = search.loadDay(spark, Path.of("/home/eljah/data/buscrawl/traffic-behavior/segment-trips/serviceDate=2026-06-21"), ZoneId.of("Europe/Moscow"));
            double loadSeconds = elapsed(start);
            start = System.nanoTime();
            var times = search.bestTimes(List.of("12078", "12112"), 8 * 3600);
            double searchSeconds = elapsed(start);
            start = System.nanoTime();
            var geometry = new BusAccessibilityMapCacheJob.ArchiveGeometry(
                    Path.of("/home/eljah/apps/buscrawl/dashboard-cache/accessibility-walk-cache-primitive.bin.gz"),
                    Path.of("/home/eljah/apps/buscrawl/dashboard-cache/accessibility-render-cache-z11.bin.gz"));
            double geometryLoadSeconds = elapsed(start);
            start = System.nanoTime();
            double[] values = geometry.totalSeconds(times);
            double walkSeconds = elapsed(start);
            geometry.verifyAgainstDaily(times);
            var state = new AccessibilityMeanAccumulator(values.length, "probe");
            state.add("2026-06-21", values);
            start = System.nanoTime();
            state.save(root.resolve("accumulator.gz"));
            double checkpointSeconds = elapsed(start);
            start = System.nanoTime();
            try (ZipOutputStream zip = new ZipOutputStream(Files.newOutputStream(root.resolve("tiles.zip")))) {
                geometry.writeTiles(zip, "weekend/0800", state.minutes());
            }
            double renderSeconds = elapsed(start);
            Map<String, Object> report = new LinkedHashMap<>();
            report.put("events", rows); report.put("destinations", times.size());
            report.put("loadSeconds", loadSeconds); report.put("searchSeconds", searchSeconds);
            report.put("geometryLoadSeconds", geometryLoadSeconds); report.put("walkSeconds", walkSeconds);
            report.put("checkpointSeconds", checkpointSeconds); report.put("renderSeconds", renderSeconds);
            report.put("segments", values.length); report.put("tiles", geometry.tileCount());
            report.put("checkpointBytes", Files.size(root.resolve("accumulator.gz")));
            report.put("bitmapZipBytes", Files.size(root.resolve("tiles.zip")));
            report.put("dailyGeometryMatches", true);
            BusAccessibilityAverageJob.atomicJson(root.resolve("report.json"), report);
            System.out.println(BusAccessibilityAverageJob.JSON.writeValueAsString(report));
        } finally { spark.stop(); }
    }
    static double elapsed(long start) { return (System.nanoTime() - start) / 1e9; }
}
