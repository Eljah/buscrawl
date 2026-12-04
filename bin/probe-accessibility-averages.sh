#!/bin/bash
set -euo pipefail
cd /home/eljah/apps/buscrawl
export SPARK_LOCAL_IP=127.0.0.1 SPARK_LOCAL_HOSTNAME=localhost
export BUS_ACCESSIBILITY_OVERLAY_TILE_MAX_ZOOM=11
export JAVA_TOOL_OPTIONS='-Xmx8g -XX:ActiveProcessorCount=4 --add-exports=java.base/sun.nio.ch=ALL-UNNAMED --add-exports=java.base/sun.util.calendar=ALL-UNNAMED --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.nio=ALL-UNNAMED --add-opens=java.base/sun.nio.ch=ALL-UNNAMED'
java -cp 'target/classes:target/dependency/*' BusAccessibilityArchiveAudit
exec java -cp 'target/classes:target/dependency/*' BusAccessibilityAverageProbe
