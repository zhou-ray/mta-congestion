# Station entry forecasts

**Refresh demand** runs on main every Monday and Thursday at 12:47 UTC. Maintainers can also dispatch it from Actions. It refreshes ridership inputs, runs the frozen R6 model, scores recent issues as observations arrive and calls the Pages workflow. The station planner refreshes independently.

[Public releases](https://github.com/zhou-ray/mta-congestion/releases) separate the fitted model and forecast history from Git. Each issue-YYYY-MM-DD ZIP contains manifest.json, forecast.npz and 90 daily grids. Load the NPZ with NumPy using allow_pickle=False. Inspect dates and ids alongside values. The field order is in the manifest. When observations are available, scores.zip on the new release reports results for recent issues. Compare errors on matching observed rows.

The workflow reuses the checksummed map and libraries in model-r6. Client files come from the current checkout. The [performance page](https://zhou-ray.github.io/mta-congestion/performance/) is generated during Pages assembly from performance.md. After deployment and live checks, cleanup keeps the newest three dashboard-input releases. Model and issue releases are retained. Only the release pointer is committed for each dashboard refresh.

## First issue

The December 27, 2026 New York issue covers December 28 through March 27, 2027. The latest complete MTA day was December 16. Of 915,840 local slots across 424 subway complexes, 424 were excluded for the spring clock change and 572 lacked 20 comparable observations. The remaining **914,844 forecasts** include R6 volume, a seasonal reference and nominal 90% prediction limits.

## Run locally

From the repository root, use the pinned dependencies, the [fitted R6 model](../demand/benchmark.md) in data/cache/volume and its [matching calibration table](../intervals/README.md). A different model hash requires a matching calibration run. The refresh needs network access. Keep the model, Parquet and generated issues outside Git.

    gh release download model-r6 -R zhou-ray/mta-congestion -p R6.ubj -D data/cache/volume
    python -m scripts.network_forecast
    node scripts/check_network.mjs
    python -m unittest discover -s tests

Each run refreshes the isolated planner cache, reads 364 completed local days, and generates 90 full days starting tomorrow. Tomorrow is lead 1. The first issue had a 12-day gap between cutoff and first target. This convention excludes elapsed hours and keeps leads within the benchmark range. Exclude ambiguous and nonexistent local hours. A missing value never means zero.

Run one writer at a time. The job stages and verifies files before renaming the complete directory and atomically updating latest.json. A same-day retry verifies and retains the original. Checksums for the first archive and manifest survived a second run unchanged. No recurring private scheduler is installed. The public planner has its own independent schedule.

## Dashboard contract

The ignored root is data/prospective/volume-v1. Read latest.json, then the issue directory named by its issue field. Verify the manifest.json hash against sha256. The manifest contains station IDs as strings, display names, boroughs, coordinates, issue and source times, model and calibration hashes, and per-day checksums, sizes and supported counts.

Load one YYYY-MM-DD.json at a time. For station index i in manifest order and New York hour h, read row 24 × i + h. Each row is null or an array in this order.

| Field | Meaning |
|---|---|
| expected | R6 expected entries, one decimal |
| typical | Rolling 52-week same-weekday and hour mean, one decimal |
| lower90, upper90 | Integer endpoints from the volume and day-type calibration |
| support | Number of matching historical observations |
| age_days | Days from the most recent matching observation to the cutoff |

Calculate relative change only for a positive reference. Display coverage and compare the same stations. Never extrapolate missing stations into a citywide total. Calibrated coverage varies by segment, especially on holidays. Entries do not establish train occupancy or service status.

The public issue archive includes forecast.npz. It preserves the original float32 values for verification. Subsequent runs score matured observed pairs against the refreshed history and write per-issue files under scores/ without modifying forecasts. They report MAE, reference MAE, WAPE, interval coverage, width and interval score. Outcomes may be revised. Once the first target falls outside the rolling history, retain the last score. Do not pool overlapping issues as independent observations. No outcomes were available at initial issue.

## Measured costs

Single local run with an unchanged warm feed. Wall times exclude Python startup. Gzip sizes estimate compressed transfers and require server compression.

| Stage or resource | Measured |
|---|---:|
| Source check and private planner refresh | 12.00 s |
| Historical grid | 9.08 s |
| Features, model, intervals and numeric checks | 0.56 s |
| Packaging and verification | 3.10 s |
| Full-precision compressed archive | 10,365,158 bytes |
| 90 daily JSON files | 23,116,629 bytes |
| Daily files individually gzipped, combined | 7,537,152 bytes |
| Manifest plus first day gzipped | 97,650 bytes |
| Node JSON parsing across all daily files | 62 ms |

The Node check reads actual files and verifies SHA-256, grid dimensions, bounds and support. Parse time excludes disk, network, validation and rendering. Only JSON is needed for the dashboard. Set an archive retention policy before enabling frequent unattended runs.

## Sprint 15B.1 · Local map

Build the [geographic assets](../geography/README.md) and the volume issue first. From the repository root run

    python -m scripts.build_demand_map
    python -m unittest discover -s tests

Open data/cache/geo/forecast.html in Chrome. The geographic preview remains available at transit_map.html. Rebuild after a new issue. This preview is local and uses trusted generated JavaScript wrappers for daily JSON to support direct file opening. The builder verifies the issue against latest.json, station order and archive. The browser checks the payload hash before using each day and retains up to three days in memory. Do not load untrusted scripts. A hosted dashboard should fetch the original JSON over HTTPS.

Open the date button for a monthly calendar. Only dates present in the archive are selectable. Arrow keys move by day or week. Escape closes the calendar. All times are New York local time.

The timeline below the map follows the current network filter, then the selected station, with pins taking priority. Network totals use the complexes with data for each hour, so coverage can vary. A single entry-count curve includes a dashed typical baseline. Shading shows the 90% prediction interval for an individual complex only. Click or drag to set the hour.

Expected entries use stepped size and color. Relative demand uses the signed percentage against the rolling reference. Uncertainty uses the width of the 90% range in entries. Scales stay fixed over time. Unsupported cells appear gray and are excluded from both sides of the comparison. The sidebar summarizes matching complexes, including all services at those complexes even when a specific route is selected. Subway demand measures station entries, not train occupancy.

Penn and WTC sum the two members' expected and typical entries before display rounding. No group forecast appears if a member is missing. The uncertainty layer always maps individual complexes. Station selection and comparison pins persist across date, hour and layer changes. Pin up to three stations or destinations to compare hourly expected entries on a shared scale. Click the chart to set the map hour. Each pin shows expected and typical entries for that hour. Choose **vs. typical** to plot each pin’s percentage change from its own hourly reference around a dashed zero line. Missing hours and undefined percentages leave gaps. Expected entries and Uncertainty retain the entry-count chart. Play advances one New York hour every 0.75 seconds at 1× speed (also available at 0.5× and 2×), stopping at 11 PM. Press Play at 11 PM to restart at midnight on the same date. Choosing a date or hour, clicking the chart, or hiding the tab pauses playback.

## Sprint 15C · Dashboard usability

Search by station, route location, neighborhood or landmark. Names and aliases take priority over nearby matches. Use the arrow keys and Enter to pick a suggestion, or Escape to dismiss it. Pin a station and choose **Add a station** to pin the next selection directly. Click a pinned row to remove it. Full network clears the selection and filters but preserves comparisons. The header help button explains the forecast layers. On phones, Find a station and Back to map connect the map and sidebar.

### Local verification

Rebuild both geography and forecast assets before testing. Keep the generated archive and map files local.

- Search for 86 St and navigate between same-name results. Confirm Times Square is first for “Times”.
- Pin three destinations, remove one, cancel adding another, then reset the map. Verify the chart tracks remaining pins.
- Open help during playback. Confirm playback pauses and Escape closes help. Change months in the calendar and check that pins persist. Verify missing hours leave gaps.
- Check outer stations and zoom limits at 320, 390, 768 and desktop widths. Check mobile search, the comparison chart and return navigation.

The local geography bundle fell from 8,974,291 to 5,755,825 bytes (35.9%) after storing street coordinates as integer offsets. All 273,028 decoded points matched the previous five-decimal coordinates within 1e-10 degrees. The generated files are uncompressed here. This measures network.js alone.

On the development machine the median time from navigation to the Forecast ready title changed from 383 to 359 ms. Five local file navigations per version used one headless Chrome session per version, a 1280 × 860 window and a document mutation observer reading performance.now(). This checks local initialization and excludes any claim about hosted latency or final paint.

## Sprint 16A · Static dashboard staging

The existing planner still owns the public URL and its scheduled refresh. Staging reads the most recent verified local issue without running ingestion, inference or a deployment. Use the pinned [geography inputs and geometry dependencies](../geography/README.md) and an existing local issue. From the repository root run

    PYTHONPATH=data/cache/geo/lib python -m scripts.stage_dashboard

Serve **only the printed release directory** on loopback for review. Replace RELEASE_ID below with the directory name from the command.

    python -m http.server 8000 --bind 127.0.0.1 --directory data/cache/dashboard-releases/RELEASE_ID

Open http://127.0.0.1:8000/ in a browser. The hosted build needs HTTPS or localhost for browser checksums. For direct file opening use the separate Sprint 15 preview. Copy link is available in the hosted build. It records station ID, up to three pins, New York date and hour, and layer. Links resolve against the release currently served and do not freeze forecasts. A missing linked date displays a fallback notice. An expired archive displays a historical replay warning.

The staging builder verifies the issue and pinned geography inputs, rebuilds the map, and writes a new content-addressed directory. A repeat build checks the existing release before returning it. Serve index.html with revalidation. Its nine versioned assets and issue-specific JSON paths are suitable for immutable caching. A fresh page requests a single day. The browser verifies its hash before parsing. Keep earlier assets available for open tabs during any future rollout.

The initial December 27 issue produced 100 files totaling 30,129,725 bytes before HTTP compression. The package deliberately includes rounded forecasts and historical references for 90 dates. It excludes the model, full-precision archive, source extracts, scores, credentials and JavaScript day wrappers. Review the data release and hosting permissions before making the bundle public. Never serve the repository or the cache parent as a web root.

### Release checks

- Run the full test suite. Build twice and confirm both runs report the same path.
- Test a subdirectory mount, open a copied link with two pins, change the date and verify that only the selected JSON day loads. Try a date outside the archive and verify the warning.
- Keep the existing public planner available until the new URL, refresh job, model provisioning, stale-data policy and rollback have been verified. Sprint 16B describes the Pages deployment configuration.

## Sprint 16B · GitHub Actions deployment

The root redirect still opens the historical planner. The separate dashboard path is `/mta-congestion/dashboard/`. The first approved snapshot covers December 28, 2026 through March 27, 2027. Only rounded forecasts, reference values, interval endpoints, support information and web assets belong in this release. The full-precision archive, scoring history, trained model and raw feeds stay local. Never commit generated dashboard files.

### Build and review

From a clean branch with the Sprint 16A prerequisites and a new output filename, run

    PYTHONPATH=data/cache/geo/lib python -m scripts.dashboard_release package --bundle data/cache/new-dashboard.zip
    python -m unittest discover -s tests

The command verifies the local issue and geography before creating a ZIP. Review the 101-file allowlist and recorded SHA-256 digest. The ZIP contains the client code as well as the forecast, so rebuild it when either changes. Do not upload unreviewed files.

### Deployment

The ZIP is a public GitHub Release asset, separate from Git history. The release pointer in `results/network/pages.json` records the approved asset ID and digest. The Pages workflow checks this digest before extracting, validates the browser file inventory, and copies only the dashboard, existing landing page and visualizations. It omits other repository paths. Use a fresh directory for each local rehearsal.

    python -m scripts.dashboard_release assemble --bundle data/cache/new-dashboard.zip --site data/cache/pages-check
    python -m http.server 8000 --bind 127.0.0.1 --directory data/cache/pages-check

Only main may deploy. Run **Publish subway site** on main to publish the current pointer. A successful scheduled planner refresh also invokes it after committing planner changes. The dashboard remains pinned until its release pointer changes. The build does not run inference or refresh forecast dates.

Run the following from a checkout matching the live planner and with the same assembled dashboard. It checks all 101 active dashboard files, the original redirect and the planner.

    python -m scripts.dashboard_release verify-live --site data/cache/pages-check

Check desktop and mobile deep links, the forecast date selector, and a second daily JSON request. The artifact contains one snapshot at a time. A tab open across releases may need to reload before selecting another date.

### Rollback

An assembly failure leaves the previous Pages deployment intact. For a broken new snapshot, restore the prior reviewed asset ID and digest via a normal commit, then dispatch the Pages workflow and run live verification. Keep prior approved assets available for this purpose. To withdraw the initial dashboard, return Pages to the original main branch root and restore the planner workflow's branch-build step. Verify the root and planner. This does not retract downloaded files.

## Production health

[Production health](https://github.com/zhou-ray/mta-congestion/actions/workflows/monitor.yml) runs daily at 03:23 UTC independently of the two refresh jobs. Open a run summary for its timestamp, refresh links, MTA lag, forecast cutoff, coverage and verification results. The badge shows the last run. Check the timestamp if monitoring itself may have stopped.

- Monday and Thursday refreshes get until midnight UTC. The latest completed run for each workflow must succeed within the current window. A successful manual recovery counts.
- The upstream observation and the active archive's last observed hour must be within 21 days. The issue must cover the latest due refresh and support at least 99% of eligible station-hours.
- The job verifies the pinned ZIP, scoring arrays, calibration and model identifiers, daily grids, station order and all live dashboard files plus the landing page and planner. It checks the active issue only.
- Failure turns the workflow red. Check the affected section, inspect the linked refresh logs, and rerun the affected workflow on main once the cause is resolved. For a stale source, check MTA availability before retrying. For a publication mismatch, check the pointer and redeploy Pages. Rerun Production health to confirm recovery.

For a local check use an up-to-date main checkout, the project Python dependencies and authenticated GitHub CLI. Run `python -m scripts.monitor`. This check does not publish or modify forecasts.
