import org.apache.spark.sql.*;
import java.nio.file.*;
import java.util.*;
import static org.apache.spark.sql.functions.*;

public class BusAccessibilityArchiveAudit {
    public static void main(String[] args) throws Exception {
        SparkSession spark = SparkSession.builder().appName("ArchiveSourceQualityAudit").master("local[2]")
                .config("spark.local.dir", BusAccessibilityAverageJob.ROOT.resolve("audit-spark").toString())
                .config("spark.sql.session.timeZone", "UTC").getOrCreate();
        spark.sparkContext().setLogLevel("WARN");
        try {
            Dataset<Row> routes = RouteTopology.load(null).createRouteMetadataDataFrame(spark)
                    .select("internalRouteId").distinct();
            List<Map<String, Object>> report = new ArrayList<>();
            for (String date : List.of("2026-10-03", "2026-10-04", "2026-10-11")) {
                Path root = Path.of("/home/eljah/data/buscrawl/bus-data-parquet-compacted");
                Dataset<Row> raw = spark.read().option("basePath", root.toString()).parquet(root.resolve("serviceDate=" + date).toString());
                Map<String, Object> day = new LinkedHashMap<>();
                day.put("date", date); day.put("rows", raw.count());
                day.put("ranges", raw.agg(min("latitude"), max("latitude"), min("longitude"), max("longitude"), min("eventTime"), max("eventTime")).toJSON().first());
                day.put("knownRouteRows", raw.join(routes, "internalRouteId").count());
                day.put("identifiedVehicleRows", raw.filter(length(trim(col("plate"))).gt(0)).count());
                day.put("kazanBoxRows", raw.filter(col("latitude").between(55.4,56.2).and(col("longitude").between(48.5,49.8))).count());
                day.put("sample", raw.select("internalRouteId", "plate", "latitude", "longitude", "eventTime").limit(5).toJSON().collectAsList());
                report.add(day);
                System.out.println(BusAccessibilityAverageJob.JSON.writeValueAsString(day));
            }
            BusAccessibilityAverageJob.atomicJson(BusAccessibilityAverageJob.ROOT.resolve("source-quality.json"), report);
        } finally { spark.stop(); }
    }
}
