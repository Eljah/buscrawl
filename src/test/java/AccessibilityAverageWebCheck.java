import com.sun.net.httpserver.HttpServer;
import java.awt.image.BufferedImage;
import java.io.*;
import java.net.*;
import java.nio.file.*;
import java.util.*;
import java.util.zip.*;
import javax.imageio.ImageIO;

public class AccessibilityAverageWebCheck {
    public static void main(String[] args) throws Exception {
        String env = System.getenv("BUS_AVERAGE_ROOT");
        if (env == null || !env.endsWith("average-web-test")) throw new IllegalStateException("Set isolated BUS_AVERAGE_ROOT ending in average-web-test");
        Path root = Path.of(env); Files.createDirectories(root);
        Path zipPath = root.resolve("stop-1.zip"), metadata = root.resolve("stop-1.json");
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        ImageIO.write(new BufferedImage(1,1,BufferedImage.TYPE_INT_ARGB), "png", bytes);
        try (ZipOutputStream zip = new ZipOutputStream(Files.newOutputStream(zipPath))) {
            zip.putNextEntry(new ZipEntry("weekday/0800/11/1300/600.png")); zip.write(bytes.toByteArray()); zip.closeEntry();
        }
        Files.writeString(metadata, "{\"status\":\"test-only\"}");
        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        BusAccessibilityAverageWeb.register(server); server.start();
        String base = "http://127.0.0.1:" + server.getAddress().getPort();
        try {
            HttpURLConnection tile = (HttpURLConnection) new URL(base + "/average-tiles/stop-1/weekday/0800/11/1300/600.png").openConnection();
            if (tile.getResponseCode()!=200 || !Arrays.equals(tile.getInputStream().readAllBytes(), bytes.toByteArray())) throw new AssertionError("ZIP PNG delivery");
            HttpURLConnection missing = (HttpURLConnection) new URL(base + "/average-tiles/stop-1/weekend/0800/11/1300/600.png").openConnection();
            if(missing.getResponseCode()!=404) throw new AssertionError("Missing tile status");
            HttpURLConnection invalid = (HttpURLConnection) new URL(base + "/api/accessibility-averages/../../secret.json").openConnection();
            if(invalid.getResponseCode()!=400) throw new AssertionError("Traversal rejection");
            Files.delete(metadata);
            HttpURLConnection unpublished = (HttpURLConnection) new URL(base + "/average-tiles/stop-1/weekday/0800/11/1300/600.png").openConnection();
            if(unpublished.getResponseCode()!=404) throw new AssertionError("Unpublished ZIP must remain hidden");
            System.out.println("Average web: ZIP PNG, missing tile, unpublished result and traversal checks passed");
        } finally { server.stop(0); Files.deleteIfExists(zipPath); Files.deleteIfExists(metadata); Files.delete(root); }
    }
}
