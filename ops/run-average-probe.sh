#!/bin/bash
set -euo pipefail
systemctl stop buscrawl-accessibility-averages.service
systemctl reset-failed 'buscrawl*'
systemd-run --unit=buscrawl-average-probe --uid=eljah \
  --property=MemoryMax=12G --property=CPUQuota=300% --property=Nice=10 \
  --property=StandardOutput=append:/home/eljah/apps/buscrawl/logs/average-probe.log \
  --property=StandardError=append:/home/eljah/apps/buscrawl/logs/average-probe.log \
  /bin/bash /tmp/probe-accessibility-averages.sh
