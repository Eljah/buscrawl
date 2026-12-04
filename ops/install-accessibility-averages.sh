#!/bin/bash
set -euo pipefail
APP=/home/eljah/apps/buscrawl
cd "$APP"
BACKUP="/home/eljah/data/buscrawl/archive-web-backup-$(date +%Y%m%d-%H%M%S).tar"
tar -cf "$BACKUP" target/classes/BusDashboardServer*.class target/classes/BusAccessibilityMapCacheJob*.class \
  target/classes/BusTransferPotentialJob*.class target/classes/dashboard/index.html
systemctl stop buscrawl-dashboard.service
if systemctl cat buscrawl-accessibility-averages.service >/dev/null 2>&1; then
  systemctl stop buscrawl-accessibility-averages.service
fi
tar -xf /tmp/buscrawl-average-update.tar -C "$APP"
chown -R eljah:eljah "$APP/target/classes" "$APP/bin/run-accessibility-averages.sh" "$APP/bin/prepare-accessibility-average-sources.py"
install -m 644 "$APP/ops/systemd/buscrawl-accessibility-averages.service" /etc/systemd/system/
install -m 644 "$APP/ops/logrotate/buscrawl-accessibility-averages" /etc/logrotate.d/buscrawl-accessibility-averages
systemctl daemon-reload
systemctl start buscrawl-dashboard.service
systemctl enable --now buscrawl-accessibility-averages.service
systemctl --no-pager status buscrawl-dashboard.service buscrawl-accessibility-averages.service
