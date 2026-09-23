import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Duration;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

public class BusJamAnalysisJob {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final DateTimeFormatter DATE_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final DateTimeFormatter HMS = DateTimeFormatter.ofPattern("HH:mm:ss");
    private static final int TTYPE_TROLLEYBUS = 1;
    private static final int TTYPE_TRAM = 2;

    public static void main(String[] args) throws Exception {
        Config config = Config.fromEnv(args);
        RouteTopology topology = RouteTopology.load(config.routesFile);
        List<RouteTopology.RouteInfo> electricRoutes = topology.getRoutes().stream()
                .filter(route -> route.getTransportType() == TTYPE_TROLLEYBUS || route.getTransportType() == TTYPE_TRAM)
                .sorted(Comparator.comparing(RouteTopology.RouteInfo::getDisplayRouteNumber)
                        .thenComparing(RouteTopology.RouteInfo::getInternalRouteId))
                .collect(Collectors.toList());
        List<RouteTopology.SegmentInfo> electricSegments = topology.getAdjacentSegments().stream()
                .filter(segment -> electricRoutes.stream().anyMatch(route -> route.getInternalRouteId().equals(segment.getInternalRouteId())))
                .collect(Collectors.toList());
        List<TurnbackPoint> turnbackCatalog = buildTurnbackCatalog(topology, electricRoutes);

        Map<String, Object> payload = new LinkedHashMap<>();
        payload.put("updatedAt", OffsetDateTime.now(ZoneOffset.UTC).toString());
        payload.put("status", "ok");
        payload.put("timezone", "Europe/Moscow");
        payload.put("catalog", catalogPayload(electricRoutes, electricSegments, turnbackCatalog));

        if (config.analyze) {
            payload.put("analysis", analyze(config, topology, electricSegments, turnbackCatalog));
        } else {
            payload.put("analysis", Map.of("status", "not_requested"));
        }

        Files.createDirectories(config.outputFile.getParent());
        Path tmp = config.outputFile.resolveSibling(config.outputFile.getFileName() + ".tmp");
        MAPPER.writerWithDefaultPrettyPrinter().writeValue(tmp.toFile(), payload);
        Files.move(tmp, config.outputFile, java.nio.file.StandardCopyOption.REPLACE_EXISTING, java.nio.file.StandardCopyOption.ATOMIC_MOVE);
        System.out.println("Wrote jam analysis cache: " + config.outputFile);
    }

    private static Map<String, Object> analyze(
            Config config,
            RouteTopology topology,
            List<RouteTopology.SegmentInfo> allSegments,
            List<TurnbackPoint> turnbackCatalog
    ) throws Exception {
        List<RouteTopology.SegmentInfo> selectedSegments = selectSegments(config, allSegments);
        if (selectedSegments.isEmpty()) {
            throw new IllegalArgumentException("No matching segments. Set BUS_JAM_SEGMENT_IDS or BUS_JAM_ROUTE_IDS with affected stops.");
        }
        Set<String> routeIds = selectedSegments.stream().map(RouteTopology.SegmentInfo::getInternalRouteId).collect(Collectors.toCollection(HashSet::new));
        Set<String> affectedStopIds = new HashSet<>();
        selectedSegments.forEach(segment -> {
            affectedStopIds.add(segment.getStartStopId());
            affectedStopIds.add(segment.getEndStopId());
        });
        Bounds bounds = Bounds.fromSegments(selectedSegments, config.bboxPaddingDegrees);

        String rawGlob = config.rawParquetDir.resolve("serviceDate=" + config.serviceDate + "/*.parquet").toString();
        String visitsGlob = config.stopVisitDir.resolve("serviceDate=" + config.serviceDate + "/*.parquet").toString();
        String visitsAllGlob = config.stopVisitDir.resolve("serviceDate=*/*.parquet").toString();

        Class.forName("org.duckdb.DuckDBDriver");
        try (Connection connection = DriverManager.getConnection("jdbc:duckdb:")) {
            List<Map<String, Object>> minuteCounts = loadMinuteCounts(connection, rawGlob, routeIds, bounds, config, Set.of("ТМ1309|16174"));
            Map<String, Object> boundaries = detectBoundaries(minuteCounts, config);
            LocalDateTime jamStart = parseBoundary(boundaries.get("jamStart"), config.probeTime.minusMinutes(60));
            LocalDateTime jamEnd = parseBoundary(boundaries.get("jamEnd"), config.probeTime.plusHours(2));
            LocalDateTime eventStart = parseBoundary(boundaries.get("firstStop"), jamStart);
            LocalDateTime commandTime = config.commandTime != null ? config.commandTime : jamStart.plusMinutes(config.commandDelayMinutes);
            boundaries.put("commandTime", commandTime.toString());

            List<Map<String, Object>> allEpisodes = loadEpisodes(connection, rawGlob, routeIds, selectedSegments, bounds, config, commandTime, eventStart, jamStart, jamEnd);
            List<Map<String, Object>> diagnosticEpisodes = allEpisodes.stream()
                    .filter(BusJamAnalysisJob::isDiagnosticEpisode)
                    .collect(Collectors.toList());
            List<Map<String, Object>> episodes = allEpisodes.stream()
                    .filter(row -> !isDiagnosticEpisode(row))
                    .collect(Collectors.toList());
            List<Map<String, Object>> turnbackDecisions = buildTurnbackDecisions(connection, visitsGlob, episodes, turnbackCatalog, config.serviceDate, commandTime, jamStart);
            List<Map<String, Object>> intervalRows = loadDirectionAwareIntervals(connection, visitsAllGlob, routeIds, config.serviceDate, jamStart, jamEnd.plusHours(4));
            addTurnbackIntervalModels(intervalRows, turnbackDecisions, jamStart, jamEnd.plusHours(4));

            Map<String, Object> result = new LinkedHashMap<>();
            result.put("status", "ok");
            Map<String, Object> request = new LinkedHashMap<>();
            request.put("serviceDate", config.serviceDate.toString());
            request.put("probeTime", config.probeTime.toString());
            request.put("routeIds", new ArrayList<>(routeIds));
            request.put("affectedStopIds", new ArrayList<>(affectedStopIds));
            request.put("direction", config.direction);
            request.put("segmentIds", selectedSegments.stream().map(RouteTopology.SegmentInfo::getSegmentId).collect(Collectors.toList()));
            result.put("request", request);
            result.put("boundaries", boundaries);
            result.put("affectedLengthMeters", Math.round(selectedSegments.stream().mapToDouble(RouteTopology.SegmentInfo::getDistanceMeters).sum()));
            result.put("segments", selectedSegments.stream().map(BusJamAnalysisJob::segmentPayload).collect(Collectors.toList()));
            result.put("minuteCounts", minuteCounts);
            result.put("queueCounts", buildQueueCounts(episodes, eventStart, jamEnd));
            result.put("gantt", episodes);
            result.put("diagnosticEpisodes", diagnosticEpisodes);
            result.put("turnbackGantt", turnbackDecisions);
            result.put("intervals", intervalRows);
            result.put("turnbackPolicy", buildTurnbackPolicy(turnbackDecisions));
            return result;
        }
    }

    private static List<RouteTopology.SegmentInfo> selectSegments(Config config, List<RouteTopology.SegmentInfo> allSegments) {
        Set<String> segmentIds = splitSet(config.segmentIds);
        Set<String> routeIds = splitSet(config.routeIds);
        Set<String> affectedStopIds = splitSet(config.affectedStopIds);
        if (segmentIds.isEmpty() && affectedStopIds.isEmpty() && config.useDefaultVakhitovaCase) {
            affectedStopIds = defaultVakhitovaStopIds();
        }
        Set<String> effectiveAffectedStopIds = affectedStopIds;
        List<RouteTopology.SegmentInfo> selected = allSegments.stream()
                .filter(segment -> segmentIds.isEmpty() || segmentIds.contains(segment.getSegmentId()))
                .filter(segment -> routeIds.isEmpty() || routeIds.contains(segment.getInternalRouteId()))
                .filter(segment -> config.direction == null || config.direction == segment.getDirection())
                .filter(segment -> effectiveAffectedStopIds.isEmpty()
                        || effectiveAffectedStopIds.contains(segment.getStartStopId())
                        || effectiveAffectedStopIds.contains(segment.getEndStopId()))
                .collect(Collectors.toList());
        if (selected.isEmpty() && config.useDefaultVakhitovaCase) {
            Set<String> defaultRoutes = Set.of("1039", "1041", "13217", "16174");
            Set<String> defaultStops = defaultVakhitovaStopIds();
            selected = allSegments.stream()
                    .filter(segment -> defaultRoutes.contains(segment.getInternalRouteId()))
                    .filter(segment -> config.direction == null || config.direction == segment.getDirection())
                    .filter(segment -> defaultStops.contains(segment.getStartStopId())
                            || defaultStops.contains(segment.getEndStopId()))
                    .collect(Collectors.toList());
        }
        return selected;
    }

    private static Set<String> defaultVakhitovaStopIds() {
        return Set.of(
                "12883", "12893",
                "12884", "12892",
                "12885", "12891",
                "12886", "12890"
        );
    }

    private static List<Map<String, Object>> loadMinuteCounts(
            Connection connection,
            String rawGlob,
            Set<String> routeIds,
            Bounds bounds,
            Config config,
            Set<String> excludedVehicleRouteKeys
    ) throws Exception {
        String sql = "WITH p AS ("
                + " SELECT plate, internalRouteId, realRouteNumber, eventTime + INTERVAL 3 HOUR AS mskTime, speed "
                + " FROM read_parquet(?) "
                + " WHERE eventTime + INTERVAL 3 HOUR BETWEEN ? AND ? "
                + " AND internalRouteId IN (" + placeholders(routeIds.size()) + ") "
                + " AND latitude BETWEEN ? AND ? AND longitude BETWEEN ? AND ? "
                + "), m AS ("
                + " SELECT date_trunc('minute', mskTime) minute_msk, "
                + " count(DISTINCT CASE WHEN NOT (plate || '|' || internalRouteId IN (" + placeholders(excludedVehicleRouteKeys.size()) + ")) THEN plate || '|' || internalRouteId END) vehicles, "
                + " count(DISTINCT CASE WHEN speed <= 2 AND NOT (plate || '|' || internalRouteId IN (" + placeholders(excludedVehicleRouteKeys.size()) + ")) THEN plate || '|' || internalRouteId END) stopped, "
                + " count(DISTINCT CASE WHEN speed <= 5 AND NOT (plate || '|' || internalRouteId IN (" + placeholders(excludedVehicleRouteKeys.size()) + ")) THEN plate || '|' || internalRouteId END) slow, "
                + " count(DISTINCT CASE WHEN speed >= 12 AND NOT (plate || '|' || internalRouteId IN (" + placeholders(excludedVehicleRouteKeys.size()) + ")) THEN plate || '|' || internalRouteId END) moving "
                + " FROM p GROUP BY 1"
                + ") SELECT strftime(minute_msk, '%Y-%m-%d %H:%M:%S'), strftime(minute_msk, '%H:%M'), vehicles, stopped, slow, moving "
                + " FROM m ORDER BY minute_msk";
        List<Object> params = new ArrayList<>();
        params.add(rawGlob);
        params.add(config.probeTime.minusHours(config.preProbeHours).format(DATE_TIME));
        params.add(config.probeTime.plusHours(config.postProbeHours).format(DATE_TIME));
        params.addAll(routeIds);
        params.add(bounds.minLat);
        params.add(bounds.maxLat);
        params.add(bounds.minLon);
        params.add(bounds.maxLon);
        params.addAll(excludedVehicleRouteKeys);
        params.addAll(excludedVehicleRouteKeys);
        params.addAll(excludedVehicleRouteKeys);
        params.addAll(excludedVehicleRouteKeys);
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            bind(statement, params);
            try (ResultSet rs = statement.executeQuery()) {
                List<Map<String, Object>> rows = new ArrayList<>();
                while (rs.next()) {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("timestamp", rs.getString(1));
                    row.put("msk", rs.getString(2));
                    row.put("vehicles", rs.getLong(3));
                    row.put("stopped", rs.getLong(4));
                    row.put("slow", rs.getLong(5));
                    row.put("moving", rs.getLong(6));
                    rows.add(row);
                }
                return rows;
            }
        }
    }

    private static Map<String, Object> detectBoundaries(List<Map<String, Object>> minuteCounts, Config config) {
        Map<String, Object> result = new LinkedHashMap<>();
        Map<String, Object> massStart = minuteCounts.stream()
                .filter(row -> longValue(row.get("stopped")) >= config.massQueueThreshold && longValue(row.get("moving")) == 0)
                .findFirst()
                .orElse(null);
        Map<String, Object> peak = minuteCounts.stream()
                .max(Comparator.comparingLong(row -> longValue(row.get("stopped"))))
                .orElse(null);
        if (massStart == null) {
            massStart = peak;
        }
        Map<String, Object> firstStop = contiguousFirstStop(minuteCounts, massStart);
        String jamEnd = null;
        if (peak != null) {
            boolean afterPeak = false;
            for (Map<String, Object> row : minuteCounts) {
                if (Objects.equals(row.get("timestamp"), peak.get("timestamp"))) {
                    afterPeak = true;
                }
                if (afterPeak && longValue(row.get("stopped")) <= config.clearStoppedThreshold) {
                    jamEnd = String.valueOf(row.get("timestamp"));
                    break;
                }
            }
        }
        result.put("firstStop", firstStop == null ? null : firstStop.get("timestamp"));
        result.put("jamStart", massStart == null ? null : massStart.get("timestamp"));
        result.put("peakTime", peak == null ? null : peak.get("timestamp"));
        result.put("peakStopped", peak == null ? 0 : peak.get("stopped"));
        result.put("jamEnd", jamEnd);
        return result;
    }

    private static Map<String, Object> contiguousFirstStop(List<Map<String, Object>> minuteCounts, Map<String, Object> massStart) {
        if (massStart == null) {
            return null;
        }
        int massIndex = -1;
        for (int i = 0; i < minuteCounts.size(); i++) {
            if (Objects.equals(minuteCounts.get(i).get("timestamp"), massStart.get("timestamp"))) {
                massIndex = i;
                break;
            }
        }
        if (massIndex < 0) {
            return massStart;
        }
        int first = massIndex;
        for (int i = massIndex - 1; i >= 0; i--) {
            Map<String, Object> previous = minuteCounts.get(i);
            Map<String, Object> next = minuteCounts.get(i + 1);
            long gapMinutes = Math.abs(Duration.between(
                    parseBoundary(previous.get("timestamp"), LocalDateTime.MIN),
                    parseBoundary(next.get("timestamp"), LocalDateTime.MIN)
            ).toMinutes());
            if (gapMinutes > 5 || (longValue(previous.get("stopped")) == 0 && longValue(previous.get("slow")) <= 1)) {
                break;
            }
            if (longValue(previous.get("stopped")) > 0) {
                first = i;
            }
        }
        return minuteCounts.get(first);
    }

    private static List<Map<String, Object>> loadEpisodes(
            Connection connection,
            String rawGlob,
            Set<String> routeIds,
            List<RouteTopology.SegmentInfo> selectedSegments,
            Bounds bounds,
            Config config,
            LocalDateTime commandTime,
            LocalDateTime eventStart,
            LocalDateTime jamStart,
            LocalDateTime jamEnd
    ) throws Exception {
        String segmentValues = selectedSegments.stream()
                .map(segment -> "(?, ?, ?, ?, ?, ?, ?, ?, ?)")
                .collect(Collectors.joining(","));
        String distanceExpression = "sqrt(power(px - (x1 + greatest(0, least(1, ((px - x1) * dx + (py - y1) * dy) / nullif(dx * dx + dy * dy, 0))) * dx), 2) "
                + "+ power(py - (y1 + greatest(0, least(1, ((px - x1) * dx + (py - y1) * dy) / nullif(dx * dx + dy * dy, 0))) * dy), 2))";
        String sql = "WITH selected_segments(internalRouteId, segmentId, segmentDirection, startOrder, endOrder, lat1, lon1, lat2, lon2) AS (VALUES " + segmentValues + "), p0 AS ("
                + " SELECT plate, internalRouteId, realRouteNumber, eventTime + INTERVAL 3 HOUR AS mskTime, eventTime, speed, latitude, longitude "
                + " FROM read_parquet(?) "
                + " WHERE eventTime + INTERVAL 3 HOUR BETWEEN ? AND ? "
                + " AND internalRouteId IN (" + placeholders(routeIds.size()) + ") "
                + " AND latitude BETWEEN ? AND ? AND longitude BETWEEN ? AND ? "
                + "), projected AS ("
                + " SELECT p0.*, s.segmentId, s.segmentDirection, (s.startOrder + s.endOrder) / 2.0 AS segmentPosition, "
                + " p0.longitude * 111000 * cos(radians((s.lat1 + s.lat2) / 2.0)) AS px, p0.latitude * 111000 AS py, "
                + " s.lon1 * 111000 * cos(radians((s.lat1 + s.lat2) / 2.0)) AS x1, s.lat1 * 111000 AS y1, "
                + " s.lon2 * 111000 * cos(radians((s.lat1 + s.lat2) / 2.0)) AS x2, s.lat2 * 111000 AS y2 "
                + " FROM p0 JOIN selected_segments s ON p0.internalRouteId = s.internalRouteId "
                + "), distances AS ("
                + " SELECT *, x2 - x1 AS dx, y2 - y1 AS dy FROM projected "
                + "), ranked AS ("
                + " SELECT *, " + distanceExpression + " AS segment_distance_m, "
                + " row_number() OVER (PARTITION BY plate, internalRouteId, eventTime ORDER BY " + distanceExpression + ") rn "
                + " FROM distances "
                + "), matched AS ("
                + " SELECT plate, internalRouteId, realRouteNumber, mskTime, eventTime, speed, latitude, longitude, segment_distance_m, segmentDirection, segmentPosition "
                + " FROM ranked WHERE rn = 1 "
                + "), p AS ("
                + " SELECT plate, internalRouteId, realRouteNumber, mskTime, eventTime, speed, latitude, longitude, segment_distance_m, segmentDirection, segmentPosition "
                + " FROM matched WHERE segment_distance_m <= ? "
                + "), slow0 AS ("
                + " SELECT * FROM p WHERE speed <= 5 "
                + "), slow AS ("
                + " SELECT *, "
                + " lag(eventTime) OVER (PARTITION BY plate, internalRouteId ORDER BY eventTime) prev_t, "
                + " lag(latitude) OVER (PARTITION BY plate, internalRouteId ORDER BY eventTime) prev_lat, "
                + " lag(longitude) OVER (PARTITION BY plate, internalRouteId ORDER BY eventTime) prev_lon, "
                + " CASE WHEN lag(eventTime) OVER (PARTITION BY plate, internalRouteId ORDER BY eventTime) IS NULL THEN 0 ELSE 111000 * sqrt(power(latitude - lag(latitude) OVER (PARTITION BY plate, internalRouteId ORDER BY eventTime), 2) + power((longitude - lag(longitude) OVER (PARTITION BY plate, internalRouteId ORDER BY eventTime)) * cos(radians(latitude)), 2)) END jump_m "
                + " FROM slow0 "
                + "), g AS ("
                + " SELECT *, sum(CASE WHEN prev_t IS NULL OR epoch(eventTime)-epoch(prev_t) > 300 THEN 1 ELSE 0 END) "
                + " OVER (PARTITION BY plate, internalRouteId ORDER BY eventTime) grp_id FROM slow "
                + "), e AS ("
                + " SELECT plate, realRouteNumber, internalRouteId, segmentDirection, min(mskTime) start_msk, max(mskTime) end_msk, "
                + " round((epoch(max(eventTime))-epoch(min(eventTime)))/60.0,1) dur_min, count(*) pts, min(speed) min_speed, max(speed) max_speed, max(jump_m) max_jump_m, "
                + " round(min(segment_distance_m),1) min_segment_distance_m, round(max(segment_distance_m),1) max_segment_distance_m, round(avg(segmentPosition),2) queue_position "
                + " FROM g GROUP BY plate, realRouteNumber, internalRouteId, segmentDirection, grp_id "
                + " HAVING count(*) >= 2 AND epoch(max(eventTime))-epoch(min(eventTime)) >= 120 "
                + " AND max(mskTime) >= CAST(? AS TIMESTAMP) "
                + " AND min(mskTime) <= CAST(? AS TIMESTAMP) "
                + ") SELECT plate, realRouteNumber, internalRouteId, segmentDirection, strftime(start_msk, '%H:%M:%S'), strftime(end_msk, '%H:%M:%S'), "
                + " dur_min, pts, min_speed, max_speed, max_jump_m, min_segment_distance_m, max_segment_distance_m, queue_position FROM e ORDER BY start_msk, plate";
        List<Object> params = new ArrayList<>();
        for (RouteTopology.SegmentInfo segment : selectedSegments) {
            params.add(segment.getInternalRouteId());
            params.add(segment.getSegmentId());
            params.add(segment.getDirection());
            params.add(segment.getStartStopOrder());
            params.add(segment.getEndStopOrder());
            params.add(segment.getStartStopLatitude());
            params.add(segment.getStartStopLongitude());
            params.add(segment.getEndStopLatitude());
            params.add(segment.getEndStopLongitude());
        }
        params.add(rawGlob);
        params.add(eventStart.format(DATE_TIME));
        params.add(jamEnd.format(DATE_TIME));
        params.addAll(routeIds);
        params.add(bounds.minLat);
        params.add(bounds.maxLat);
        params.add(bounds.minLon);
        params.add(bounds.maxLon);
        params.add(config.segmentMatchMeters);
        params.add(jamStart.format(DATE_TIME));
        params.add(jamEnd.format(DATE_TIME));
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            bind(statement, params);
            try (ResultSet rs = statement.executeQuery()) {
                List<Map<String, Object>> rows = new ArrayList<>();
                while (rs.next()) {
                    LocalDateTime rawStart = LocalDateTime.parse(config.serviceDate + " " + rs.getString(5), DATE_TIME);
                    LocalDateTime rawEnd = LocalDateTime.parse(config.serviceDate + " " + rs.getString(6), DATE_TIME);
                    LocalDateTime clippedStart = rawStart.isBefore(eventStart) ? eventStart : rawStart;
                    LocalDateTime clippedEnd = rawEnd.isAfter(jamEnd) ? jamEnd : rawEnd;
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("plate", rs.getString(1));
                    row.put("routeNumber", rs.getString(2));
                    row.put("internalRouteId", rs.getString(3));
                    row.put("segmentDirection", rs.getInt(4));
                    row.put("startMsk", clippedStart.toLocalTime().format(HMS));
                    row.put("endMsk", clippedEnd.toLocalTime().format(HMS));
                    row.put("durationMinutes", Math.round(Duration.between(clippedStart, clippedEnd).toSeconds() / 6.0) / 10.0);
                    row.put("rawEpisodeStartMsk", rs.getString(5));
                    row.put("rawEpisodeEndMsk", rs.getString(6));
                    row.put("rawEpisodeDurationMinutes", rs.getDouble(7));
                    row.put("preExistingAtEventStart", rawStart.isBefore(eventStart));
                    row.put("continuesAfterJamEnd", rawEnd.isAfter(jamEnd));
                    row.put("points", rs.getLong(8));
                    row.put("minSpeed", rs.getDouble(9));
                    row.put("maxSpeed", rs.getDouble(10));
                    row.put("maxJumpMeters", rs.getDouble(11));
                    row.put("minSegmentDistanceMeters", rs.getDouble(12));
                    row.put("maxSegmentDistanceMeters", rs.getDouble(13));
                    row.put("queuePosition", rs.getDouble(14));
                    String status;
                    if (rs.getDouble(11) > config.unreliableJumpMeters) {
                        status = "unreliable_coordinate_episode";
                    } else if (rawStart.isBefore(commandTime)) {
                        status = "already_trapped_before_command";
                    } else {
                        status = "post_command_affected_episode";
                    }
                    row.put("status", status);
                    rows.add(row);
                }
                List<Map<String, Object>> mergedRows = mergeVehicleEpisodes(rows, config.serviceDate);
                applyFifoExitOrder(mergedRows, config.serviceDate);
                return mergedRows;
            }
        }
    }

    private static List<Map<String, Object>> mergeVehicleEpisodes(List<Map<String, Object>> rows, LocalDate serviceDate) {
        Map<String, List<Map<String, Object>>> byVehicleRoute = rows.stream()
                .collect(Collectors.groupingBy(row -> row.get("plate") + "|" + row.get("internalRouteId")));
        List<Map<String, Object>> merged = new ArrayList<>();
        for (List<Map<String, Object>> group : byVehicleRoute.values()) {
            group.sort(Comparator.comparing(row -> parseEpisodeTime(serviceDate, row.get("startMsk"))));
            Map<String, Object> current = null;
            for (Map<String, Object> row : group) {
                if (current == null) {
                    current = new LinkedHashMap<>(row);
                    continue;
                }
                LocalDateTime currentEnd = parseEpisodeTime(serviceDate, current.get("endMsk"));
                LocalDateTime nextStart = parseEpisodeTime(serviceDate, row.get("startMsk"));
                if (!nextStart.isAfter(currentEnd.plusSeconds(90))) {
                    mergeEpisodeInto(current, row, serviceDate);
                } else {
                    merged.add(current);
                    current = new LinkedHashMap<>(row);
                }
            }
            if (current != null) {
                merged.add(current);
            }
        }
        merged.sort(Comparator
                .comparing((Map<String, Object> row) -> parseEpisodeTime(serviceDate, row.get("startMsk")))
                .thenComparing(row -> String.valueOf(row.get("routeNumber")))
                .thenComparing(row -> String.valueOf(row.get("plate"))));
        return merged;
    }

    private static void mergeEpisodeInto(Map<String, Object> target, Map<String, Object> source, LocalDate serviceDate) {
        LocalDateTime targetStart = parseEpisodeTime(serviceDate, target.get("startMsk"));
        LocalDateTime targetEnd = parseEpisodeTime(serviceDate, target.get("endMsk"));
        LocalDateTime sourceStart = parseEpisodeTime(serviceDate, source.get("startMsk"));
        LocalDateTime sourceEnd = parseEpisodeTime(serviceDate, source.get("endMsk"));
        LocalDateTime start = targetStart.isBefore(sourceStart) ? targetStart : sourceStart;
        LocalDateTime end = targetEnd.isAfter(sourceEnd) ? targetEnd : sourceEnd;
        target.put("startMsk", start.toLocalTime().format(HMS));
        target.put("endMsk", end.toLocalTime().format(HMS));
        target.put("durationMinutes", Math.round(Duration.between(start, end).toSeconds() / 6.0) / 10.0);
        target.put("rawEpisodeStartMsk", minTimeString(target.get("rawEpisodeStartMsk"), source.get("rawEpisodeStartMsk")));
        target.put("rawEpisodeEndMsk", maxTimeString(target.get("rawEpisodeEndMsk"), source.get("rawEpisodeEndMsk")));
        target.put("rawEpisodeDurationMinutes", doubleValue(target.get("rawEpisodeDurationMinutes")) + doubleValue(source.get("rawEpisodeDurationMinutes")));
        target.put("points", longValue(target.get("points")) + longValue(source.get("points")));
        target.put("minSpeed", Math.min(doubleValue(target.get("minSpeed")), doubleValue(source.get("minSpeed"))));
        target.put("maxSpeed", Math.max(doubleValue(target.get("maxSpeed")), doubleValue(source.get("maxSpeed"))));
        target.put("maxJumpMeters", Math.max(doubleValue(target.get("maxJumpMeters")), doubleValue(source.get("maxJumpMeters"))));
        target.put("minSegmentDistanceMeters", Math.min(doubleValue(target.get("minSegmentDistanceMeters")), doubleValue(source.get("minSegmentDistanceMeters"))));
        target.put("maxSegmentDistanceMeters", Math.max(doubleValue(target.get("maxSegmentDistanceMeters")), doubleValue(source.get("maxSegmentDistanceMeters"))));
        target.put("queuePosition", Math.min(doubleValue(target.get("queuePosition")), doubleValue(source.get("queuePosition"))));
        target.put("preExistingAtEventStart", Boolean.TRUE.equals(target.get("preExistingAtEventStart")) || Boolean.TRUE.equals(source.get("preExistingAtEventStart")));
        target.put("continuesAfterJamEnd", Boolean.TRUE.equals(target.get("continuesAfterJamEnd")) || Boolean.TRUE.equals(source.get("continuesAfterJamEnd")));
        target.put("mergedEpisode", true);
        if ("unreliable_coordinate_episode".equals(source.get("status")) || "unreliable_coordinate_episode".equals(target.get("status"))) {
            target.put("status", "unreliable_coordinate_episode");
        } else if ("already_trapped_before_command".equals(source.get("status")) || "already_trapped_before_command".equals(target.get("status"))) {
            target.put("status", "already_trapped_before_command");
        }
    }

    private static String minTimeString(Object left, Object right) {
        if (left == null) {
            return String.valueOf(right);
        }
        if (right == null) {
            return String.valueOf(left);
        }
        return String.valueOf(left).compareTo(String.valueOf(right)) <= 0 ? String.valueOf(left) : String.valueOf(right);
    }

    private static String maxTimeString(Object left, Object right) {
        if (left == null) {
            return String.valueOf(right);
        }
        if (right == null) {
            return String.valueOf(left);
        }
        return String.valueOf(left).compareTo(String.valueOf(right)) >= 0 ? String.valueOf(left) : String.valueOf(right);
    }

    private static void applyFifoExitOrder(List<Map<String, Object>> rows, LocalDate serviceDate) {
        Map<String, List<Map<String, Object>>> byRouteDirection = rows.stream()
                .collect(Collectors.groupingBy(row -> String.valueOf(row.get("internalRouteId"))));
        for (List<Map<String, Object>> group : byRouteDirection.values()) {
            group.sort(Comparator
                    .comparing((Map<String, Object> row) -> parseEpisodeTime(serviceDate, row.get("startMsk")))
                    .thenComparing(row -> doubleValue(row.get("queuePosition")))
                    .thenComparing(row -> String.valueOf(row.get("plate"))));
            LocalDateTime latestExit = null;
            for (Map<String, Object> row : group) {
                LocalDateTime start = parseEpisodeTime(serviceDate, row.get("startMsk"));
                LocalDateTime end = parseEpisodeTime(serviceDate, row.get("endMsk"));
                if (latestExit != null && end.isBefore(latestExit)) {
                    row.put("observedEndMsk", row.get("endMsk"));
                    row.put("endMsk", latestExit.toLocalTime().format(HMS));
                    row.put("durationMinutes", Math.round(Duration.between(start, latestExit).toSeconds() / 6.0) / 10.0);
                    row.put("fifoExitAdjusted", true);
                } else {
                    row.put("fifoExitAdjusted", false);
                    latestExit = end;
                }
            }
        }
        rows.sort(Comparator
                .comparing((Map<String, Object> row) -> parseEpisodeTime(serviceDate, row.get("startMsk")))
                .thenComparing(row -> String.valueOf(row.get("routeNumber")))
                .thenComparing(row -> String.valueOf(row.get("plate"))));
    }

    private static LocalDateTime parseEpisodeTime(LocalDate serviceDate, Object value) {
        return LocalDateTime.parse(serviceDate + " " + value, DATE_TIME);
    }

    private static List<Map<String, Object>> buildTurnbackDecisions(
            Connection connection,
            String visitsGlob,
            List<Map<String, Object>> episodes,
            List<TurnbackPoint> turnbackCatalog,
            LocalDate serviceDate,
            LocalDateTime commandTime,
            LocalDateTime jamStart
    ) throws Exception {
        List<Map<String, Object>> result = new ArrayList<>();
        for (Map<String, Object> episode : episodes) {
            String routeId = String.valueOf(episode.get("internalRouteId"));
            String plate = String.valueOf(episode.get("plate"));
            String episodeStartMsk = String.valueOf(episode.get("startMsk"));
            List<TurnbackPoint> routeTurnbacks = turnbackCatalog.stream()
                    .filter(point -> point.internalRouteId.equals(routeId))
                    .collect(Collectors.toList());
            TurnbackVisit visit = lastTurnbackVisit(connection, visitsGlob, plate, routeId, routeTurnbacks, serviceDate, episodeStartMsk);
            Map<String, Object> row = new LinkedHashMap<>(episode);
            if (visit != null) {
                row.put("turnbackStopId", visit.stopId);
                row.put("turnbackStopName", visit.stopName);
                row.put("turnbackDirection", visit.direction);
                row.put("turnbackTime", visit.time.toLocalTime().format(HMS));
            } else {
                row.put("turnbackStopId", null);
                row.put("turnbackStopName", null);
                row.put("turnbackDirection", null);
                row.put("turnbackTime", null);
            }
            row.put("turnbackSortTime", visit == null ? row.get("startMsk") : visit.time.toLocalTime().format(HMS));
            String status = String.valueOf(episode.get("status"));
            String decision;
            if (visit == null) {
                decision = "no_known_turnback_before_jam";
            } else if (visit.time.isBefore(commandTime)) {
                decision = "already_past_turnback_before_command";
            } else if (!visit.time.isBefore(jamStart)) {
                decision = "too_late_after_queue_started";
            } else {
                decision = "could_turn";
            }
            row.put("turnbackDecision", decision);
            result.add(row);
        }
        result.sort(Comparator
                .comparing((Map<String, Object> row) -> parseEpisodeTime(serviceDate, row.get("turnbackSortTime")))
                .thenComparing(row -> String.valueOf(row.get("routeNumber")))
                .thenComparing(row -> String.valueOf(row.get("plate"))));
        return result;
    }

    private static boolean isDiagnosticEpisode(Map<String, Object> row) {
        if (Boolean.TRUE.equals(row.get("fifoExitAdjusted")) && row.containsKey("observedEndMsk")) {
            double adjustedMinutes = doubleValue(row.get("durationMinutes"));
            double rawMinutes = doubleValue(row.get("rawEpisodeDurationMinutes"));
            return adjustedMinutes > rawMinutes * 1.75;
        }
        if ("unreliable_coordinate_episode".equals(row.get("status"))) {
            return doubleValue(row.get("durationMinutes")) < 30.0 || longValue(row.get("points")) < 25;
        }
        return false;
    }

    private static List<Map<String, Object>> buildQueueCounts(
            List<Map<String, Object>> episodes,
            LocalDateTime eventStart,
            LocalDateTime jamEnd
    ) {
        List<Map<String, Object>> rows = new ArrayList<>();
        LocalDateTime cursor = eventStart.withSecond(0).withNano(0);
        LocalDateTime end = jamEnd.withSecond(0).withNano(0);
        while (!cursor.isAfter(end)) {
            int count = 0;
            for (Map<String, Object> episode : episodes) {
                LocalDateTime start = LocalDateTime.parse(eventStart.toLocalDate() + " " + episode.get("startMsk"), DATE_TIME);
                LocalDateTime finish = LocalDateTime.parse(eventStart.toLocalDate() + " " + episode.get("endMsk"), DATE_TIME);
                if (cursor.plusMinutes(1).isAfter(start) && !cursor.isAfter(finish)) {
                    count++;
                }
            }
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("timestamp", cursor.format(DATE_TIME));
            row.put("msk", cursor.toLocalTime().format(DateTimeFormatter.ofPattern("HH:mm")));
            row.put("standingVehicles", count);
            rows.add(row);
            cursor = cursor.plusMinutes(1);
        }
        return rows;
    }

    private static TurnbackVisit lastTurnbackVisit(
            Connection connection,
            String visitsGlob,
            String plate,
            String routeId,
            List<TurnbackPoint> routeTurnbacks,
            LocalDate serviceDate,
            String jamStart
    ) throws Exception {
        if (routeTurnbacks.isEmpty()) {
            return null;
        }
        Set<String> stopIds = routeTurnbacks.stream().map(point -> point.stopId).collect(Collectors.toSet());
        String sql = "SELECT stopId, stopName, direction, enteredStopLocalTime "
                + "FROM read_parquet(?) WHERE plate = ? AND internalRouteId = ? "
                + "AND stopId IN (" + placeholders(stopIds.size()) + ") "
                + "AND enteredStopLocalTime <= CAST(? AS TIMESTAMP) "
                + "AND enteredStopLocalTime >= CAST(? AS TIMESTAMP) - INTERVAL 120 MINUTE "
                + "ORDER BY enteredStopLocalTime DESC LIMIT 1";
        List<Object> params = new ArrayList<>();
        params.add(visitsGlob);
        params.add(plate);
        params.add(routeId);
        params.addAll(stopIds);
        params.add(serviceDate + " " + jamStart);
        params.add(serviceDate + " " + jamStart);
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            bind(statement, params);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) {
                    return null;
                }
                return new TurnbackVisit(
                        rs.getString(1),
                        rs.getString(2),
                        rs.getInt(3),
                        LocalDateTime.parse(String.valueOf(rs.getObject(4)).replace('T', ' ').substring(0, 19), DATE_TIME)
                );
            }
        }
    }

    private static List<Map<String, Object>> loadDirectionAwareIntervals(
            Connection connection,
            String visitsAllGlob,
            Set<String> routeIds,
            LocalDate serviceDate,
            LocalDateTime windowStart,
            LocalDateTime windowEnd
    ) throws Exception {
        String sql = "WITH visits AS ("
                + " SELECT DISTINCT serviceDate, routeNumber, internalRouteId, stopId, stopName, direction, enteredStopLocalTime AS t "
                + " FROM read_parquet(?) WHERE internalRouteId IN (" + placeholders(routeIds.size()) + ") "
                + " AND CAST(enteredStopLocalTime AS TIME) BETWEEN CAST(? AS TIME) AND CAST(? AS TIME)"
                + "), gaps AS ("
                + " SELECT serviceDate, routeNumber, internalRouteId, stopId, stopName, direction, "
                + " round((epoch(lead(t) OVER (PARTITION BY serviceDate, internalRouteId, stopId, direction ORDER BY t))-epoch(t))/60.0,1) AS gap_min "
                + " FROM visits"
                + "), stats AS ("
                + " SELECT routeNumber, internalRouteId, stopId, stopName, direction, "
                + " round(min(CASE WHEN serviceDate <> CAST(? AS DATE) THEN gap_min END),1) normal_min_gap, "
                + " round(avg(CASE WHEN serviceDate <> CAST(? AS DATE) THEN gap_min END),1) normal_avg_gap, "
                + " round(max(CASE WHEN serviceDate <> CAST(? AS DATE) THEN gap_min END),1) normal_max_gap, "
                + " round(min(CASE WHEN serviceDate = CAST(? AS DATE) THEN gap_min END),1) event_min_gap, "
                + " round(avg(CASE WHEN serviceDate = CAST(? AS DATE) THEN gap_min END),1) event_avg_gap, "
                + " round(max(CASE WHEN serviceDate = CAST(? AS DATE) THEN gap_min END),1) event_max_gap, "
                + " count(DISTINCT CASE WHEN serviceDate <> CAST(? AS DATE) THEN serviceDate END) baseline_days, "
                + " count(CASE WHEN serviceDate = CAST(? AS DATE) THEN gap_min END) event_gap_count "
                + " FROM gaps WHERE gap_min IS NOT NULL GROUP BY routeNumber, internalRouteId, stopId, stopName, direction"
                + ") SELECT * FROM stats WHERE event_max_gap IS NOT NULL ORDER BY event_max_gap DESC NULLS LAST";
        List<Object> params = new ArrayList<>();
        params.add(visitsAllGlob);
        params.addAll(routeIds);
        params.add(windowStart.toLocalTime().format(HMS));
        params.add(windowEnd.toLocalTime().format(HMS));
        for (int i = 0; i < 8; i++) {
            params.add(serviceDate.toString());
        }
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            bind(statement, params);
            try (ResultSet rs = statement.executeQuery()) {
                List<Map<String, Object>> rows = new ArrayList<>();
                while (rs.next()) {
                    Map<String, Object> row = new LinkedHashMap<>();
                    row.put("routeNumber", rs.getString(1));
                    row.put("internalRouteId", rs.getString(2));
                    row.put("stopId", rs.getString(3));
                    row.put("stopName", rs.getString(4));
                    row.put("direction", rs.getInt(5));
                    row.put("normalMinGap", nullableDouble(rs, 6));
                    row.put("normalAvgGap", nullableDouble(rs, 7));
                    row.put("normalMaxGap", nullableDouble(rs, 8));
                    row.put("eventMinGap", nullableDouble(rs, 9));
                    row.put("eventAvgGap", nullableDouble(rs, 10));
                    row.put("eventMaxGap", nullableDouble(rs, 11));
                    row.put("baselineDays", rs.getLong(12));
                    row.put("eventGapCount", rs.getLong(13));
                    rows.add(row);
                }
                return rows;
            }
        }
    }

    private static void addTurnbackIntervalModels(
            List<Map<String, Object>> intervals,
            List<Map<String, Object>> turnbackDecisions,
            LocalDateTime windowStart,
            LocalDateTime windowEnd
    ) {
        long durationMinutes = Math.max(1, Duration.between(windowStart, windowEnd).toMinutes());
        Map<String, Long> turnableByRoute = turnbackDecisions.stream()
                .filter(row -> "could_turn".equals(row.get("turnbackDecision")))
                .collect(Collectors.groupingBy(row -> String.valueOf(row.get("internalRouteId")), Collectors.counting()));
        for (Map<String, Object> row : intervals) {
            String routeId = String.valueOf(row.get("internalRouteId"));
            double actualAvg = doubleValue(row.get("eventAvgGap"));
            long actualVisits = actualAvg <= 0 ? 1 : Math.max(1, Math.round(durationMinutes / actualAvg) + 1);
            long turnable = turnableByRoute.getOrDefault(routeId, 0L);
            for (int share : List.of(100, 75, 50, 25)) {
                long added = Math.round(turnable * (share / 100.0));
                double modeled = durationMinutes / (double) Math.max(1, actualVisits + added - 1);
                row.put("modeledAvgGapTurn" + share, Math.round(modeled * 10.0) / 10.0);
            }
        }
    }

    private static Map<String, Object> buildTurnbackPolicy(List<Map<String, Object>> turnbackDecisions) {
        long reliable = turnbackDecisions.stream().filter(row -> !"unreliable".equals(row.get("turnbackDecision"))).count();
        long turnable = turnbackDecisions.stream().filter(row -> "could_turn".equals(row.get("turnbackDecision"))).count();
        Map<String, Object> policy = new LinkedHashMap<>();
        policy.put("turnableVehicles", turnable);
        policy.put("reliableAffectedVehicles", reliable);
        policy.put("note", "Do not blindly turn 100%. Use modeled interval columns to balance healthy-side headway against post-clearance recovery reserve.");
        policy.put("recommendedRule", "Turn early vehicles while healthy-side intervals exceed normal average; then hold/stage a recovery reserve near the blockage boundary.");
        return policy;
    }

    private static Map<String, Object> catalogPayload(
            List<RouteTopology.RouteInfo> routes,
            List<RouteTopology.SegmentInfo> segments,
            List<TurnbackPoint> turnbacks
    ) {
        Map<String, Object> catalog = new LinkedHashMap<>();
        catalog.put("routes", routes.stream().map(route -> Map.of(
                "internalRouteId", route.getInternalRouteId(),
                "routeNumber", route.getDisplayRouteNumber(),
                "transportType", route.getTransportType()
        )).collect(Collectors.toList()));
        catalog.put("segments", segments.stream().map(BusJamAnalysisJob::segmentPayload).collect(Collectors.toList()));
        catalog.put("turnbacks", turnbacks.stream().map(point -> {
            Map<String, Object> row = new LinkedHashMap<>();
            row.put("internalRouteId", point.internalRouteId);
            row.put("routeNumber", point.routeNumber);
            row.put("stopId", point.stopId);
            row.put("stopName", point.stopName);
            row.put("direction", point.direction);
            row.put("pairedStopId", point.pairedStopId);
            row.put("pairedDirection", point.pairedDirection);
            row.put("latitude", point.latitude);
            row.put("longitude", point.longitude);
            return row;
        }).collect(Collectors.toList()));
        return catalog;
    }

    private static Map<String, Object> segmentPayload(RouteTopology.SegmentInfo segment) {
        Map<String, Object> row = new LinkedHashMap<>();
        row.put("segmentId", segment.getSegmentId());
        row.put("internalRouteId", segment.getInternalRouteId());
        row.put("routeNumber", segment.getRouteNumber());
        row.put("direction", segment.getDirection());
        row.put("startStopId", segment.getStartStopId());
        row.put("startStopName", segment.getStartStopName());
        row.put("endStopId", segment.getEndStopId());
        row.put("endStopName", segment.getEndStopName());
        row.put("distanceMeters", segment.getDistanceMeters());
        row.put("startLatitude", segment.getStartStopLatitude());
        row.put("startLongitude", segment.getStartStopLongitude());
        row.put("endLatitude", segment.getEndStopLatitude());
        row.put("endLongitude", segment.getEndStopLongitude());
        return row;
    }

    private static List<TurnbackPoint> buildTurnbackCatalog(RouteTopology topology, List<RouteTopology.RouteInfo> electricRoutes) {
        Set<String> routeIds = electricRoutes.stream().map(RouteTopology.RouteInfo::getInternalRouteId).collect(Collectors.toSet());
        List<RouteTopology.RouteStopInfo> stops = topology.getRouteStops().stream()
                .filter(stop -> routeIds.contains(stop.getInternalRouteId()))
                .collect(Collectors.toList());
        List<TurnbackPoint> result = new ArrayList<>();
        for (RouteTopology.RouteStopInfo stop : stops) {
            RouteTopology.RouteStopInfo pair = stops.stream()
                    .filter(other -> other.getDirection() != stop.getDirection())
                    .filter(other -> distanceMeters(stop.getStopLatitude(), stop.getStopLongitude(), other.getStopLatitude(), other.getStopLongitude()) <= 250)
                    .min(Comparator.comparingDouble(other -> distanceMeters(stop.getStopLatitude(), stop.getStopLongitude(), other.getStopLatitude(), other.getStopLongitude())))
                    .orElse(null);
            if (pair != null) {
                result.add(new TurnbackPoint(
                        stop.getInternalRouteId(),
                        stop.getRouteNumber(),
                        stop.getStopId(),
                        stop.getStopName(),
                        stop.getDirection(),
                        pair.getStopId(),
                        pair.getDirection(),
                        stop.getStopLatitude(),
                        stop.getStopLongitude()
                ));
            }
        }
        return result;
    }

    private static void bind(PreparedStatement statement, List<Object> params) throws Exception {
        for (int i = 0; i < params.size(); i++) {
            statement.setObject(i + 1, params.get(i));
        }
    }

    private static String placeholders(int count) {
        if (count <= 0) {
            return "NULL";
        }
        return java.util.stream.IntStream.range(0, count).mapToObj(i -> "?").collect(Collectors.joining(","));
    }

    private static Set<String> splitSet(String raw) {
        if (raw == null || raw.isBlank()) {
            return Set.of();
        }
        return java.util.Arrays.stream(raw.split(","))
                .map(String::trim)
                .filter(value -> !value.isEmpty())
                .collect(Collectors.toCollection(HashSet::new));
    }

    private static LocalDateTime parseBoundary(Object value, LocalDateTime fallback) {
        if (value == null) {
            return fallback;
        }
        return LocalDateTime.parse(String.valueOf(value).replace('T', ' ').substring(0, 19), DATE_TIME);
    }

    private static long longValue(Object value) {
        if (value instanceof Number) {
            return ((Number) value).longValue();
        }
        if (value == null) {
            return 0;
        }
        return Long.parseLong(String.valueOf(value));
    }

    private static double doubleValue(Object value) {
        if (value instanceof Number) {
            return ((Number) value).doubleValue();
        }
        if (value == null || String.valueOf(value).isBlank() || "null".equals(value)) {
            return 0;
        }
        return Double.parseDouble(String.valueOf(value));
    }

    private static Double nullableDouble(ResultSet rs, int index) throws Exception {
        double value = rs.getDouble(index);
        return rs.wasNull() ? null : value;
    }

    private static double distanceMeters(double lat1, double lon1, double lat2, double lon2) {
        double earthRadiusMeters = 6_371_000;
        double phi1 = Math.toRadians(lat1);
        double phi2 = Math.toRadians(lat2);
        double dPhi = Math.toRadians(lat2 - lat1);
        double dLambda = Math.toRadians(lon2 - lon1);
        double a = Math.sin(dPhi / 2) * Math.sin(dPhi / 2)
                + Math.cos(phi1) * Math.cos(phi2) * Math.sin(dLambda / 2) * Math.sin(dLambda / 2);
        return 2 * earthRadiusMeters * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));
    }

    private static final class Config {
        private final Path rawParquetDir;
        private final Path stopVisitDir;
        private final Path outputFile;
        private final String routesFile;
        private final LocalDate serviceDate;
        private final LocalDateTime probeTime;
        private final LocalDateTime commandTime;
        private final String routeIds;
        private final String segmentIds;
        private final String affectedStopIds;
        private final Integer direction;
        private final boolean analyze;
        private final boolean useDefaultVakhitovaCase;
        private final int preProbeHours;
        private final int postProbeHours;
        private final int commandDelayMinutes;
        private final int massQueueThreshold;
        private final int clearStoppedThreshold;
        private final double bboxPaddingDegrees;
        private final double unreliableJumpMeters;
        private final double segmentMatchMeters;

        private Config(
                Path rawParquetDir,
                Path stopVisitDir,
                Path outputFile,
                String routesFile,
                LocalDate serviceDate,
                LocalDateTime probeTime,
                LocalDateTime commandTime,
                String routeIds,
                String segmentIds,
                String affectedStopIds,
                Integer direction,
                boolean analyze,
                boolean useDefaultVakhitovaCase,
                int preProbeHours,
                int postProbeHours,
                int commandDelayMinutes,
                int massQueueThreshold,
                int clearStoppedThreshold,
                double bboxPaddingDegrees,
                double unreliableJumpMeters,
                double segmentMatchMeters
        ) {
            this.rawParquetDir = rawParquetDir;
            this.stopVisitDir = stopVisitDir;
            this.outputFile = outputFile;
            this.routesFile = routesFile;
            this.serviceDate = serviceDate;
            this.probeTime = probeTime;
            this.commandTime = commandTime;
            this.routeIds = routeIds;
            this.segmentIds = segmentIds;
            this.affectedStopIds = affectedStopIds;
            this.direction = direction;
            this.analyze = analyze;
            this.useDefaultVakhitovaCase = useDefaultVakhitovaCase;
            this.preProbeHours = preProbeHours;
            this.postProbeHours = postProbeHours;
            this.commandDelayMinutes = commandDelayMinutes;
            this.massQueueThreshold = massQueueThreshold;
            this.clearStoppedThreshold = clearStoppedThreshold;
            this.bboxPaddingDegrees = bboxPaddingDegrees;
            this.unreliableJumpMeters = unreliableJumpMeters;
            this.segmentMatchMeters = segmentMatchMeters;
        }

        private static Config fromEnv(String[] args) {
            Map<String, String> env = System.getenv();
            LocalDate serviceDate = LocalDate.parse(env.getOrDefault("BUS_JAM_SERVICE_DATE", "2026-09-19"));
            LocalDateTime probe = LocalDateTime.parse(env.getOrDefault("BUS_JAM_PROBE_TIME", serviceDate + "T15:00:00"));
            String commandRaw = env.getOrDefault("BUS_JAM_COMMAND_TIME", "").trim();
            String directionRaw = env.getOrDefault("BUS_JAM_DIRECTION", "").trim();
            return new Config(
                    Path.of(env.getOrDefault("BUS_PARQUET_DIR", "/home/eljah/data/buscrawl/bus-data-parquet-compacted")),
                    Path.of(env.getOrDefault("BUS_STOP_VISIT_DIR", "/home/eljah/data/buscrawl/stop-last-pass/stop-visit-events")),
                    Path.of(env.getOrDefault("BUS_JAM_REPORT_CACHE_FILE", "/home/eljah/apps/buscrawl/dashboard-cache/jam-analysis.json")),
                    env.getOrDefault("BUS_ROUTES_FILE", ""),
                    serviceDate,
                    probe,
                    commandRaw.isEmpty() ? null : LocalDateTime.parse(commandRaw),
                    env.getOrDefault("BUS_JAM_ROUTE_IDS", "1039,1041,13217,16174"),
                    env.getOrDefault("BUS_JAM_SEGMENT_IDS", ""),
                    env.getOrDefault("BUS_JAM_AFFECTED_STOP_IDS", ""),
                    directionRaw.isEmpty() ? null : Integer.parseInt(directionRaw),
                    !"catalog".equalsIgnoreCase(args.length == 0 ? "analyze" : args[0]),
                    Boolean.parseBoolean(env.getOrDefault("BUS_JAM_USE_DEFAULT_VAKHITOVA_CASE", "true")),
                    Integer.parseInt(env.getOrDefault("BUS_JAM_PRE_PROBE_HOURS", "4")),
                    Integer.parseInt(env.getOrDefault("BUS_JAM_POST_PROBE_HOURS", "6")),
                    Integer.parseInt(env.getOrDefault("BUS_JAM_COMMAND_DELAY_MINUTES", "10")),
                    Integer.parseInt(env.getOrDefault("BUS_JAM_MASS_QUEUE_THRESHOLD", "8")),
                    Integer.parseInt(env.getOrDefault("BUS_JAM_CLEAR_STOPPED_THRESHOLD", "2")),
                    Double.parseDouble(env.getOrDefault("BUS_JAM_BBOX_PADDING_DEGREES", "0.003")),
                    Double.parseDouble(env.getOrDefault("BUS_JAM_UNRELIABLE_JUMP_METERS", "500")),
                    Double.parseDouble(env.getOrDefault("BUS_JAM_SEGMENT_MATCH_METERS", "120"))
            );
        }
    }

    private static final class Bounds {
        private final double minLat;
        private final double maxLat;
        private final double minLon;
        private final double maxLon;

        private Bounds(double minLat, double maxLat, double minLon, double maxLon) {
            this.minLat = minLat;
            this.maxLat = maxLat;
            this.minLon = minLon;
            this.maxLon = maxLon;
        }

        private static Bounds fromSegments(List<RouteTopology.SegmentInfo> segments, double padding) {
            double minLat = segments.stream().flatMapToDouble(s -> java.util.stream.DoubleStream.of(s.getStartStopLatitude(), s.getEndStopLatitude())).min().orElse(0) - padding;
            double maxLat = segments.stream().flatMapToDouble(s -> java.util.stream.DoubleStream.of(s.getStartStopLatitude(), s.getEndStopLatitude())).max().orElse(0) + padding;
            double minLon = segments.stream().flatMapToDouble(s -> java.util.stream.DoubleStream.of(s.getStartStopLongitude(), s.getEndStopLongitude())).min().orElse(0) - padding;
            double maxLon = segments.stream().flatMapToDouble(s -> java.util.stream.DoubleStream.of(s.getStartStopLongitude(), s.getEndStopLongitude())).max().orElse(0) + padding;
            return new Bounds(minLat, maxLat, minLon, maxLon);
        }
    }

    private static final class TurnbackPoint {
        private final String internalRouteId;
        private final String routeNumber;
        private final String stopId;
        private final String stopName;
        private final int direction;
        private final String pairedStopId;
        private final int pairedDirection;
        private final double latitude;
        private final double longitude;

        private TurnbackPoint(String internalRouteId, String routeNumber, String stopId, String stopName, int direction, String pairedStopId, int pairedDirection, double latitude, double longitude) {
            this.internalRouteId = internalRouteId;
            this.routeNumber = routeNumber;
            this.stopId = stopId;
            this.stopName = stopName;
            this.direction = direction;
            this.pairedStopId = pairedStopId;
            this.pairedDirection = pairedDirection;
            this.latitude = latitude;
            this.longitude = longitude;
        }
    }

    private static final class TurnbackVisit {
        private final String stopId;
        private final String stopName;
        private final int direction;
        private final LocalDateTime time;

        private TurnbackVisit(String stopId, String stopName, int direction, LocalDateTime time) {
            this.stopId = stopId;
            this.stopName = stopName;
            this.direction = direction;
            this.time = time;
        }
    }
}
