#!/bin/bash
set -euo pipefail
# Archive mode deliberately prevents old timers and dependencies starting ingestion.
APP=/home/eljah/apps/buscrawl
STATE=/home/eljah/data/buscrawl/archive-mode
mkdir -p "$STATE" /etc/systemd/system/buscrawl-dashboard.service.d
systemctl list-unit-files 'buscrawl*' --no-pager > "$STATE/unit-files-before.txt"
systemctl list-units --all 'buscrawl*' --no-pager > "$STATE/units-before.txt"
mapfile -t units < <(systemctl list-unit-files 'buscrawl*' --no-legend | awk '{print $1}' | grep -v '^buscrawl-dashboard.service$')
for unit in "${units[@]}"; do
  systemctl disable --now "$unit" || true
  mkdir -p "/etc/systemd/system/$unit.d"
  printf '[Unit]\nConditionPathExists=/home/eljah/data/buscrawl/enable-legacy-jobs\n' > "/etc/systemd/system/$unit.d/archive-mode.conf"
done
printf '[Unit]\nWants=\nAfter=\nWants=network-online.target\nAfter=network-online.target\n[Service]\nRestartSec=30\n' > /etc/systemd/system/buscrawl-dashboard.service.d/archive-mode.conf
systemctl daemon-reload
systemctl reset-failed buscrawl-dashboard.service
systemctl enable --now buscrawl-dashboard.service
systemctl list-jobs --no-pager
systemctl status buscrawl-dashboard.service --no-pager
