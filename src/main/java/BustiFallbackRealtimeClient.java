import io.socket.client.IO;
import io.socket.client.Socket;
import io.socket.emitter.Emitter;
import okhttp3.Cookie;
import okhttp3.CookieJar;
import okhttp3.HttpUrl;
import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import org.json.JSONArray;
import org.json.JSONObject;

import java.io.IOException;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public final class BustiFallbackRealtimeClient implements AutoCloseable {
    private static final ZoneId CITY_ZONE = ZoneId.of(
            System.getenv().getOrDefault("BUS_CITY_TIMEZONE", "Europe/Moscow")
    );
    private static final DateTimeFormatter DATE_FORMAT = DateTimeFormatter.ofPattern(
            "yyyy-MM-dd HH:mm:ss",
            Locale.ROOT
    );

    private final String url;
    private final RouteMapper routeMapper;
    private final BusRawJsonSpool rawSpool;
    private final int placeId;
    private final String placeSlug;
    private final boolean preloadAllRoutes;
    private final boolean followBusAmounts;
    private final double minLat;
    private final double maxLat;
    private final double minLon;
    private final double maxLon;
    private final Set<Integer> transportTypes = Set.of(0, 1, 2);
    private final List<String> preloadRouteIds;
    private final Set<String> subscribedRouteIds = ConcurrentHashMap.newKeySet();
    private final Map<String, Emitter.Listener> routeListeners = new ConcurrentHashMap<>();
    private final AtomicLong written = new AtomicLong();
    private final AtomicLong skippedUnknownRoute = new AtomicLong();
    private final AtomicLong skippedOutOfBounds = new AtomicLong();
    private volatile Socket socket;
    private volatile boolean running;
    private volatile long lastWriteEpochMillis;

    public BustiFallbackRealtimeClient(String url, RouteMapper routeMapper, BusRawJsonSpool rawSpool) {
        this.url = url;
        this.routeMapper = routeMapper;
        this.rawSpool = rawSpool;
        this.placeId = Integer.parseInt(System.getenv().getOrDefault("BUS_BUSTI_PLACE_ID", "10"));
        this.placeSlug = System.getenv().getOrDefault("BUS_BUSTI_PLACE_SLUG", "kazan");
        this.preloadAllRoutes = Boolean.parseBoolean(System.getenv().getOrDefault(
                "BUS_BUSTI_PRELOAD_ALL_ROUTES",
                "true"
        ));
        this.followBusAmounts = Boolean.parseBoolean(System.getenv().getOrDefault(
                "BUS_BUSTI_FOLLOW_BUS_AMOUNTS",
                "false"
        ));
        this.minLat = Double.parseDouble(System.getenv().getOrDefault("BUS_BUSTI_MIN_LAT",
                System.getenv().getOrDefault("BUS_NAVI_MIN_LAT", "55.55")));
        this.maxLat = Double.parseDouble(System.getenv().getOrDefault("BUS_BUSTI_MAX_LAT",
                System.getenv().getOrDefault("BUS_NAVI_MAX_LAT", "56.05")));
        this.minLon = Double.parseDouble(System.getenv().getOrDefault("BUS_BUSTI_MIN_LON",
                System.getenv().getOrDefault("BUS_NAVI_MIN_LON", "48.75")));
        this.maxLon = Double.parseDouble(System.getenv().getOrDefault("BUS_BUSTI_MAX_LON",
                System.getenv().getOrDefault("BUS_NAVI_MAX_LON", "49.55")));
        this.preloadRouteIds = parseRouteIds(System.getenv().getOrDefault("BUS_BUSTI_PRELOAD_ROUTE_IDS", ""));
    }

    public synchronized void start() throws Exception {
        if (running) {
            return;
        }
        InMemoryCookieJar cookieJar = new InMemoryCookieJar();
        OkHttpClient client = new OkHttpClient.Builder()
                .cookieJar(cookieJar)
                .addInterceptor(chain -> {
                    Request request = chain.request().newBuilder()
                            .header("Origin", url)
                            .header("Referer", url + "/" + placeSlug + "/")
                            .header("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/136.0.0.0 Safari/537.36")
                            .build();
                    return chain.proceed(request);
                })
                .build();
        prefetchCitySession(client);

        IO.setDefaultOkHttpCallFactory(client);
        IO.setDefaultOkHttpWebSocketFactory(client);

        IO.Options options = new IO.Options();
        options.transports = new String[]{"polling", "websocket"};

        Socket newSocket = IO.socket(url, options);
        newSocket.on(Socket.EVENT_CONNECT, args -> onConnect(newSocket));
        newSocket.on(Socket.EVENT_DISCONNECT, args -> System.out.println("Busti fallback disconnected"));
        newSocket.on(Socket.EVENT_CONNECT_ERROR, args -> System.err.println("Busti fallback connect error: " + firstArg(args)));
        if (followBusAmounts) {
            newSocket.on("ru.bustime.bus_amounts__" + placeId, args -> onBusAmounts(newSocket, args));
        }
        socket = newSocket;
        running = true;
        System.out.println("Busti fallback starting: " + url);
        newSocket.connect();
    }

    private void prefetchCitySession(OkHttpClient client) throws IOException {
        Request request = new Request.Builder()
                .url(url + "/" + placeSlug + "/")
                .header("User-Agent", "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Chrome/136.0.0.0 Safari/537.36")
                .get()
                .build();
        try (Response response = client.newCall(request).execute()) {
            if (!response.isSuccessful()) {
                throw new IOException("Busti city session HTTP " + response.code());
            }
        }
    }

    public synchronized void stop() {
        if (!running) {
            return;
        }
        Socket current = socket;
        socket = null;
        running = false;
        subscribedRouteIds.clear();
        routeListeners.clear();
        if (current != null) {
            current.off();
            current.disconnect();
            current.close();
        }
        System.out.println("Busti fallback stopped");
    }

    public boolean isRunning() {
        return running;
    }

    public long getWritten() {
        return written.get();
    }

    public long getLastWriteEpochMillis() {
        return lastWriteEpochMillis;
    }

    public String diagnostics() {
        return String.format(
                Locale.ROOT,
                "running=%s written=%d lastWriteAgeSec=%d skippedUnknownRoute=%d skippedOutOfBounds=%d subscribed=%d",
                running,
                written.get(),
                lastWriteEpochMillis <= 0L ? -1L : Math.max(0L, (System.currentTimeMillis() - lastWriteEpochMillis) / 1000L),
                skippedUnknownRoute.get(),
                skippedOutOfBounds.get(),
                subscribedRouteIds.size()
        );
    }

    private void onConnect(Socket connectedSocket) {
        System.out.println("Busti fallback connected");
        subscribedRouteIds.clear();
        routeListeners.clear();

        send(connectedSocket, "2probe");
        send(connectedSocket, "3probe");
        send(connectedSocket, "5");

        emit(connectedSocket, "join", "ru.bustime.city__" + placeId);
        if (followBusAmounts) {
            emit(connectedSocket, "join", "ru.bustime.bus_amounts__" + placeId);
        }

        if (!preloadRouteIds.isEmpty()) {
            System.out.printf(
                    Locale.ROOT,
                    "Busti fallback preloading configured Kazan route subscriptions: routes=%d ids=%s%n",
                    preloadRouteIds.size(),
                    preloadRouteIds
            );
            for (String routeId : preloadRouteIds) {
                if (subscribeRouteIfAllowed(connectedSocket, routeId)) {
                    requestRouteSnapshot(connectedSocket, routeId);
                }
            }
        } else if (preloadAllRoutes) {
            List<String> routeIds = routeMapper.getActiveInternalRouteIdsForPlaceAndTransportTypes(placeId, transportTypes);
            System.out.printf(
                    Locale.ROOT,
                    "Busti fallback preloading Kazan route subscriptions: placeId=%d slug=%s routes=%d%n",
                    placeId,
                    placeSlug,
                    routeIds.size()
            );
            for (String routeId : routeIds) {
                if (subscribeRouteIfAllowed(connectedSocket, routeId)) {
                    requestRouteSnapshot(connectedSocket, routeId);
                }
            }
        }
    }

    private void onBusAmounts(Socket connectedSocket, Object[] args) {
        if (args.length == 0 || !(args[0] instanceof JSONObject)) {
            return;
        }
        JSONObject data = (JSONObject) args[0];
        JSONObject amounts = data.optJSONObject("busamounts");
        if (amounts == null) {
            return;
        }
        System.out.println("Busti fallback bus amounts received: " + amounts);
        for (String key : amounts.keySet()) {
            String internalRouteId = key.split("_")[0];
            if (internalRouteId.isBlank() || "all".equals(internalRouteId)) {
                continue;
            }
            if (subscribeRouteIfAllowed(connectedSocket, internalRouteId)) {
                requestRouteSnapshot(connectedSocket, internalRouteId);
            }
        }
    }

    private boolean subscribeRouteIfAllowed(Socket connectedSocket, String internalRouteId) {
        if (!routeMapper.isActiveRouteForPlaceAndTransportTypes(internalRouteId, placeId, transportTypes)) {
            skippedUnknownRoute.incrementAndGet();
            return false;
        }
        if (!subscribedRouteIds.add(internalRouteId)) {
            return false;
        }
        subscribeRoute(connectedSocket, internalRouteId);
        return true;
    }

    private void subscribeRoute(Socket connectedSocket, String internalRouteId) {
        String eventName = "ru.bustime.bus_mode10__" + internalRouteId;
        Emitter.Listener previous = routeListeners.remove(eventName);
        if (previous != null) {
            connectedSocket.off(eventName, previous);
        }

        Emitter.Listener listener = args -> {
            if (args.length == 0 || !(args[0] instanceof JSONObject)) {
                return;
            }
            JSONObject data = (JSONObject) args[0];
            JSONObject routeData = data.optJSONObject("bdata_mode10");
            if (routeData != null) {
                handleRouteData(internalRouteId, routeData);
            }
        };
        routeListeners.put(eventName, listener);
        connectedSocket.on(eventName, listener);
        emit(connectedSocket, "join", eventName);
    }

    private void requestRouteSnapshot(Socket connectedSocket, String routeId) {
        emit(connectedSocket, "rpc_bdata", new JSONObject()
                .put("bus_id", routeId)
                .put("mode", 10)
                .put("mobile", 0));
    }

    private void handleRouteData(String internalRouteId, JSONObject routeData) {
        if (!routeMapper.isActiveRouteForPlaceAndTransportTypes(internalRouteId, placeId, transportTypes)) {
            skippedUnknownRoute.incrementAndGet();
            return;
        }
        JSONArray buses = routeData.optJSONArray("l");
        if (buses == null) {
            return;
        }
        String realRouteNumber = routeMapper.getRealRouteNumber(internalRouteId);
        long routeWritten = 0L;
        for (int i = 0; i < buses.length(); i++) {
            try {
                JSONObject bus = buses.getJSONObject(i);
                Instant observedAt = Instant.now();
                double latitude = bus.getDouble("y");
                double longitude = bus.getDouble("x");
                if (latitude < minLat || latitude > maxLat || longitude < minLon || longitude > maxLon) {
                    skippedOutOfBounds.incrementAndGet();
                    continue;
                }
                long originalSourceTimestampSec = bus.optLong("ts", observedAt.getEpochSecond());
                long sourceTimestampSec = observedAt.getEpochSecond();
                JSONObject row = new JSONObject()
                        .put("source", "busti")
                        .put("internalRouteId", internalRouteId)
                        .put("realRouteNumber", realRouteNumber)
                        .put("latitude", latitude)
                        .put("longitude", longitude)
                        .put("speed", bus.optInt("s", 0))
                        .put("plate", bus.optString("g", ""))
                        .put("timestamp", observedAt.getEpochSecond())
                        .put("readableTime", DATE_FORMAT.format(observedAt.atZone(CITY_ZONE)))
                        .put("sourceTimestamp", sourceTimestampSec)
                        .put("originalBustiTimestamp", originalSourceTimestampSec)
                        .put("originalBustiReadableTime", DATE_FORMAT.format(Instant.ofEpochSecond(originalSourceTimestampSec).atZone(CITY_ZONE)))
                        .put("sourceReadableTime", DATE_FORMAT.format(Instant.ofEpochSecond(sourceTimestampSec).atZone(CITY_ZONE)));
                rawSpool.append(row.toString());
                lastWriteEpochMillis = System.currentTimeMillis();
                routeWritten++;
            } catch (Exception e) {
                System.err.println("Failed to convert Busti fallback unit: " + e.getMessage());
            }
        }
        if (routeWritten > 0L) {
            long total = written.addAndGet(routeWritten);
            System.out.printf(
                    Locale.ROOT,
                    "Busti fallback route update: route=%s id=%s buses=%d written=%d totalWritten=%d%n",
                    realRouteNumber,
                    internalRouteId,
                    buses.length(),
                    routeWritten,
                    total
            );
        }
    }

    private static void emit(Socket socket, String event, Object payload) {
        socket.emit(event, payload);
    }

    private static void send(Socket socket, String message) {
        socket.send(message);
    }

    private static Object firstArg(Object[] args) {
        return args.length == 0 ? "" : args[0];
    }

    private static List<String> parseRouteIds(String value) {
        if (value == null || value.isBlank()) {
            return List.of();
        }
        return java.util.Arrays.stream(value.split("[,;\\s]+"))
                .map(String::trim)
                .filter(item -> !item.isEmpty())
                .distinct()
                .collect(Collectors.toUnmodifiableList());
    }

    private static final class InMemoryCookieJar implements CookieJar {
        private final Map<String, List<Cookie>> cookiesByHost = new ConcurrentHashMap<>();

        @Override
        public void saveFromResponse(HttpUrl url, List<Cookie> cookies) {
            if (cookies.isEmpty()) {
                return;
            }
            List<Cookie> existing = new ArrayList<>(cookiesByHost.getOrDefault(url.host(), List.of()));
            for (Cookie cookie : cookies) {
                existing.removeIf(current -> current.name().equals(cookie.name())
                        && current.domain().equals(cookie.domain())
                        && current.path().equals(cookie.path()));
                existing.add(cookie);
            }
            cookiesByHost.put(url.host(), Collections.unmodifiableList(existing));
        }

        @Override
        public List<Cookie> loadForRequest(HttpUrl url) {
            List<Cookie> result = new ArrayList<>();
            long now = System.currentTimeMillis();
            for (Map.Entry<String, List<Cookie>> entry : cookiesByHost.entrySet()) {
                for (Cookie cookie : entry.getValue()) {
                    if (cookie.expiresAt() <= now) {
                        continue;
                    }
                    if (matches(url, cookie)) {
                        result.add(cookie);
                    }
                }
            }
            return result;
        }

        private static boolean matches(HttpUrl url, Cookie cookie) {
            String host = url.host();
            String domain = cookie.domain();
            return host.equals(domain) || host.endsWith("." + domain);
        }
    }

    @Override
    public void close() {
        stop();
    }
}
