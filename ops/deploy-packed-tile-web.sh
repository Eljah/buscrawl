#!/bin/bash
set -euo pipefail
APP=/home/eljah/apps/buscrawl
cd "$APP"
BACKUP=/home/eljah/data/buscrawl/packed-web-backup-$(date +%Y%m%d-%H%M%S).tar
tar -cf "$BACKUP" target/classes/BusDashboardServer*.class target/classes/BusAccessibilityAverageWeb*.class target/classes/dashboard/accessibility-averages.html
# Only the web JVM is restarted; the calculation JVM and its checkpoints are untouched.
systemctl stop buscrawl-dashboard.service
tar -xf /tmp/buscrawl-packed-web.tar -C "$APP"
systemctl start buscrawl-dashboard.service
install -m 644 ops/systemd/buscrawl-png-packing.service /etc/systemd/system/
systemctl daemon-reload
