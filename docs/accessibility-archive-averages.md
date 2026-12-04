# Archive weekday/weekend accessibility

## Archive mode

`ops/enable-archive-web.sh` disables existing buscrawl timers/services except the
dashboard and adds an `enable-legacy-jobs` condition to their units. The dashboard
no longer starts streaming through `Wants=`. Existing parquet, tiles, JSON and
other server applications are retained. The change survives reboot. Restoring
legacy jobs requires explicitly removing their archive-mode drop-ins (or creating
the condition file) and re-enabling the desired units; do not enable them all blindly.

The new independent `buscrawl-accessibility-averages.service` runs the finite
archive pipeline. It is not a daily ingestion job. It uses a single-instance lock,
8 GiB JVM heap, 12 GiB service memory limit and a 300% CPU quota. It resumes after
reboot; failures have a 15-minute retry delay and a start-rate limit.

## Data and meaning

The origin catalog is generated from the complete existing route topology, not
from the enabled-origin list. It uses the same same-name connected-component
clustering as the admin page (180 m geographic distance, not measured walking
distance). On 2026-12-04 this produced 1,174 clusters covering 2,075 stop IDs.
The previous admin catalog had two additional configured/index entries duplicating
stop sets; those are not duplicated in the new calculation.

Each origin has weekday (Monday-Friday) and weekend (Saturday-Sunday) results at
00:00, 00:15, ..., 23:45. Public holidays are not classified separately. Journeys
do not cross midnight. Night departures can wait for transport later the same day.

For each historical day, the existing production transfer search computes best
transport times. Its static graph (up to two transfers) and route-network fallback
are reused, with the existing default ten-ride fallback bound. Missing per-origin
static files use the route-network search rather than silently dropping the origin.
This retains the production candidate-search limits and is not a new unbounded
optimal-routing proof.

For each road fragment we minimize `transport + walk` for that day first, then
average those daily minima within its day type and departure time. The primitive
walk cache and existing renderer are reused. The probe compares every segment
against the existing daily geometry calculation.

The mean is conditional on reachability: unavailable observations are not zero,
and a point with no reachable observations is transparent. Partial-day coverage
can therefore bias a historical mean; this is an observed-data map, not a timetable
guarantee. Clipping to 800 minutes happens only when rendering, not before averaging.
Times in the accumulator are rounded to whole seconds. We do not average RGB
channels: the multistop green/yellow/red ramp is not linear in RGB.

## Source coverage

`prepare-accessibility-average-sources.py` lists date partitions only. It reuses
existing segment trips and prepares missing prerequisites in its own `prepared/`
directory. It never writes into existing production parquet partitions. It refuses
to silently ignore a missing derived date unless a saved audit demonstrates no
recognized routes or no vehicle identities in its raw observations.

The initial inventory contains 126 segment-trip dates between 2026-06-04 and
2026-10-15. Three additional raw dates were audited:

* 2026-10-03: 18,646 rows; zero rows join known route IDs; 161 nonblank vehicle IDs.
* 2026-10-04: 10,951 rows; zero rows join known route IDs; 123 nonblank vehicle IDs.
* 2026-10-11: 353 rows across 33 seconds; zero nonblank vehicle IDs.

These are retained in raw and explicitly listed in `coverage.json` as excluded
from the current average. Recovering a reliable route/vehicle mapping would require
a new source revision and recalculation. They are not represented as completed
transport observations or zero journey times. Days absent from raw are also not
invented. Existing segment-trip partitions are reused, not independently rebuilt
or certified for complete intraday raw coverage by this change.

## Storage, publication, restart

One origin is fully processed before advancing. There is no new journeys parquet
and no daily bitmap corpus. For each of its 192 slots an atomic gzip checkpoint
stores `sumSeconds:int64`, `reachableCount:int32`, a source/geometry fingerprint
and the dates already included. The day marker is only a shortcut; all checkpoint
date sets are checked again before final rendering. Repeating an interrupted day
does not double count it. Corrupt checkpoints fail visibly rather than being reset
silently. A new fingerprint cannot be mixed into an older published result.

After all dates, PNG tiles at zooms 10 and 11 are written into one ZIP per origin.
The ZIP is published atomically, followed by metadata. Only then are that origin's
own checkpoints removed. If interrupted after publication, cleanup is retried at
the next startup. Existing production data is never removed. The web serves one
requested PNG entry without extracting the ZIP.

Output root: `/home/eljah/data/buscrawl/accessibility-averages`:

* `catalog.json`: all origins, including not-yet-computed ones.
* `sources.json`, `coverage.json`, `source-quality.json`: input coverage and audit.
* `status.json`, `capacity.json`: progress and sizing.
* `stop-ID.zip` and `stop-ID.json`: completed bitmaps and metadata.
* `work/stop-ID/`: only the currently computed origin's temporary accumulators.
* `probe/`: isolated benchmark output, not published as a mean.

`BUS_AVERAGE_RESERVE_BYTES` defaults to 20 GiB. Free space is checked before work
and each slot. Preparation is monitored every five seconds. Low space stops the
job with checkpoints retained; retrying does not discard results. This is a reserve,
not an assurance that the entire archive fits.

## Measurements, 2026-12-04

Initial probe: Tasma, 2026-06-21, 08:00; 133,781 segment events, 539 destinations.
The walk cache has 276,999 road fragments and 46,906,222 candidate associations.

| Stage | Seconds |
| --- | ---: |
| Load/index a day | 26.56 |
| Load shared geometry | 36.73 |
| Search one departure | 1.34 |
| Calculate road times | 1.03 |
| Save one accumulator | 0.53 |
| Render/package one snapshot | 1.70 |

The single-sample accumulator was 666,279 bytes; its 21 PNGs in ZIP were 153,007
bytes. Storing daily bitmaps for 126 days would multiply bitmap storage by the
number of days; the accumulator instead remains two sets of 96 slots per origin.
The uncompressed checkpoint payload bound including header allowance is
650,788,608 bytes (about 621 MiB), plus one replacement slot while saving. Gzip
size, render staging, JVM temporary files and logs must also be allowed for.

The illustrative projection `1174 * 192 * 153007` is about 34.49 GB / 32.12 GiB
for final archives. A single observed map is not an upper bound: average maps and
other origins can compress differently. At deployment the filesystem had about
28.94 GB / 26.95 GiB free. Full completion therefore does not fit with a 20 GiB
reserve; approximately another 25-35 GiB or more is needed, subject to measurements
of completed origins. No old data was deleted to make this estimate fit.

The first production slots were approximately 1.4-1.8 seconds per departure after
warmup. Do not extrapolate an exact all-origin deadline from one origin/day; the
workload is 147,924 origin-days and can take months sequentially.

## Web and verification

`/buscrawl/accessibility-averages` lists all origins, supports Russian text search,
map picking, both day types and all 96 quarter-hours. The map uses PNG tiles from
the archive and explicit +/- zoom. Unfinished origins are clearly labelled.
The old `/buscrawl/accessibility-map` remains available for daily historical maps.

Validation: `mvn -DskipTests test-compile`, followed by
`java -cp target/classes:target/test-classes AccessibilityMeanAccumulatorCheck`
(use `;` in the classpath on Windows). The check covers missing values, averaging
before clipping, repeated-day idempotence, persistence, fingerprint mismatch and
corruption rejection. `BusAccessibilityAverageProbe` validates shared geometry and
records timings/sizes. `bin/check-average-accessibility-ui.cjs` uses Playwright
through `PLAYWRIGHT_MODULE` and `CHROMIUM_PATH` to check catalog, all times, Russian
search, controls and mobile overflow.

## Progress and packed historical tiles

`/api/accessibility-averages/progress.json` reads only catalog, source dates,
publication filenames, current status and the current origin's daily completion
markers. The result is cached for 15 seconds; the page polls every 30 seconds.
Published origins require both metadata and ZIP. Current-origin progress counts
96 calculation slices per source day; reaching 100% is not publication until
the rendering stage has completed. This needs no restart of the calculation JVM.

`bin/pack-accessibility-tiles.py` migrates the old daily and aggregate PNG trees
to ZIP_STORED archives under `dashboard-cache/tiles/.packed`. Daily archives are
per origin/date, aggregate archives per origin/month or origin/year. Original
URLs remain unchanged. `PackedTileStore` reads individual ZIP entries with a
bounded 16-archive index cache; unpacked files remain the fallback.

The migration requires the old map/aggregate producers to remain stopped. It
persists a plan and receipts under `/home/eljah/data/buscrawl/png-packing`, uses
a process lock, preserves a 20 GiB reserve and publishes each archive only after
SHA-256 verification and fsync. Before deleting originals it verifies sample
tiles through HTTP, then checks every remaining original against the manifest.
An interrupted deletion resumes from the immutable published archive. Only empty
source directories are removed; unexpected or changed files stop the migration.
`buscrawl-png-packing.service` is reboot-resumable and runs at low CPU/I/O priority.
Inspect `png-packing/status.json` and the service journal for progress.

The new average job does not read old PNGs and is unaffected. Existing offline
render/aggregate/recovery scripts that read original tile paths are NOT ZIP-aware;
do not re-enable those archive-mode-disabled producers without adapting their
input/completeness checks (or restoring the required archive entries first).
The web reader supports both storage layouts, including all five daily modes.

Tests: `PackedTilesAndProgressCheck`, `bin/check-packed-tile-migration.py` (Linux,
isolated fixture; tests interrupted deletion and restart), and the Playwright
average-page check. The deployment script restarts only the dashboard JVM.
