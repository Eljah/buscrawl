#!/usr/bin/env bash
set -euo pipefail

APP_DIR="${BUSCRAWL_APP_DIR:-/home/eljah/apps/buscrawl}"
cd "$APP_DIR"

export BUS_PARQUET_DIR="${BUS_PARQUET_DIR:-/home/eljah/data/buscrawl/bus-data-parquet-compacted}"
export BUS_STOP_VISIT_DIR="${BUS_STOP_VISIT_DIR:-/home/eljah/data/buscrawl/stop-last-pass/stop-visit-events}"
export BUS_JAM_REPORT_CACHE_FILE="${BUS_JAM_REPORT_CACHE_FILE:-/home/eljah/apps/buscrawl/dashboard-cache/jam-analysis.json}"
export BUS_JAM_SERVICE_DATE="${BUS_JAM_SERVICE_DATE:-2026-09-19}"
export BUS_JAM_PROBE_TIME="${BUS_JAM_PROBE_TIME:-${BUS_JAM_SERVICE_DATE}T15:00:00}"
export BUS_JAM_COMMAND_TIME="${BUS_JAM_COMMAND_TIME:-${BUS_JAM_SERVICE_DATE}T14:30:00}"
export BUS_JAM_ROUTE_IDS="${BUS_JAM_ROUTE_IDS:-1039,1041,13217,16174}"
export BUS_JAM_USE_DEFAULT_VAKHITOVA_CASE="${BUS_JAM_USE_DEFAULT_VAKHITOVA_CASE:-true}"

exec /usr/bin/java -cp "target/classes:target/dependency/*" BusJamAnalysisJob analyze
