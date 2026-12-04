import com.sun.net.httpserver.*;
import java.io.*;
import java.nio.file.*;
import java.util.zip.*;

/** Serves immutable final PNGs directly from one ZIP per origin. */
public final class BusAccessibilityAverageWeb {
    static final Path ROOT = Path.of(System.getenv().getOrDefault("BUS_AVERAGE_ROOT",
            "/home/eljah/data/buscrawl/accessibility-averages"));

    static void register(HttpServer server) {
        server.createContext("/accessibility-progress.js", exchange -> {
            try (InputStream in = BusAccessibilityAverageWeb.class.getResourceAsStream("/dashboard/accessibility-progress.js")) {
                send(exchange, in == null ? 404 : 200, "application/javascript; charset=utf-8", in == null ? new byte[0] : in.readAllBytes());
            }
        });
        server.createContext("/accessibility-averages", exchange -> {
            try (InputStream in = BusAccessibilityAverageWeb.class.getResourceAsStream("/dashboard/accessibility-averages.html")) {
                send(exchange, in == null ? 404 : 200, "text/html; charset=utf-8", in == null ? new byte[0] : in.readAllBytes());
            }
        });
        server.createContext("/api/accessibility-averages/", exchange -> {
            String path = exchange.getRequestURI().getPath().substring("/api/accessibility-averages/".length());
            exchange.getResponseHeaders().set("Cache-Control", "no-store");
            if (path.equals("progress.json")) {
                try { send(exchange, 200, "application/json; charset=utf-8", AccessibilityProgress.read(ROOT)); }
                catch (IOException e) { send(exchange, 503, "application/json", "{}".getBytes()); }
                return;
            }
            if (!path.matches("(catalog|status|capacity|coverage|stop-[0-9]+)\\.json")) {
                send(exchange, 400, "application/json", "{}".getBytes()); return;
            }
            Path file = ROOT.resolve(path);
            send(exchange, Files.isRegularFile(file) ? 200 : 404, "application/json; charset=utf-8",
                    Files.isRegularFile(file) ? Files.readAllBytes(file) : "{}".getBytes());
        });
        server.createContext("/average-tiles/", exchange -> {
            String path = exchange.getRequestURI().getPath().substring("/average-tiles/".length());
            if (!path.matches("stop-[0-9]+/(weekday|weekend)/[0-9]{4}/(10|11)/[0-9]+/[0-9]+\\.png")) {
                send(exchange, 400, "image/png", new byte[0]); return;
            }
            int slash = path.indexOf('/');
            Path file = ROOT.resolve(path.substring(0, slash) + ".zip");
            Path meta = ROOT.resolve(path.substring(0, slash) + ".json");
            if (!Files.isRegularFile(file) || !Files.isRegularFile(meta)) {
                send(exchange, 404, "image/png", new byte[0]); return;
            }
            try (ZipFile zip = new ZipFile(file.toFile())) {
                ZipEntry entry = zip.getEntry(path.substring(slash + 1));
                if (entry == null) { send(exchange, 404, "image/png", new byte[0]); return; }
                try (InputStream in = zip.getInputStream(entry)) {
                    exchange.getResponseHeaders().set("Cache-Control", "public, max-age=3600");
                    send(exchange, 200, "image/png", in.readAllBytes());
                }
            }
        });
    }

    static void send(HttpExchange exchange, int status, String type, byte[] bytes) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", type);
        exchange.sendResponseHeaders(status, bytes.length == 0 ? -1 : bytes.length);
        try (OutputStream out = exchange.getResponseBody()) { if (bytes.length > 0) out.write(bytes); }
    }
}
