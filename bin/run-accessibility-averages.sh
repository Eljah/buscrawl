#!/bin/bash
set -euo pipefail
cd /home/eljah/apps/buscrawl
export BUS_AVERAGE_ROOT=${BUS_AVERAGE_ROOT:-/home/eljah/data/buscrawl/accessibility-averages}
mkdir -p "$BUS_AVERAGE_ROOT"
exec 8>"$BUS_AVERAGE_ROOT/orchestrator.lock"
flock -n 8 || exit 0
export SPARK_LOCAL_IP=127.0.0.1 SPARK_LOCAL_HOSTNAME=localhost
export BUS_ACCESSIBILITY_OVERLAY_TILE_MAX_ZOOM=11
export JAVA_TOOL_OPTIONS='-Xmx8g -XX:ActiveProcessorCount=4 -Djava.util.concurrent.ForkJoinPool.common.parallelism=2 --add-exports=java.base/sun.nio.ch=ALL-UNNAMED --add-exports=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED'
java -cp 'target/classes:target/dependency/*' BusAccessibilityAverageJob catalog
if ! python3 -c 'import json,os; from pathlib import Path; p=Path(os.environ["BUS_AVERAGE_ROOT"])/"source-quality.json"; assert p.exists() and all("identifiedVehicleRows" in d for d in json.loads(p.read_text()))'; then
  java -cp 'target/classes:target/dependency/*' BusAccessibilityArchiveAudit
fi
python3 bin/prepare-accessibility-average-sources.py
exec java -Dspark.driver.host=127.0.0.1 -Dspark.driver.bindAddress=127.0.0.1 \
  -cp 'target/classes:target/dependency/*' BusAccessibilityAverageJob
