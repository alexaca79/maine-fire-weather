---
title: Maine Fire Weather ingestion
description: Public Maine Forest Service station, boundary, and fire-danger collection in Microsoft Fabric.
---

## Start here

Collect public Maine Forest Service station observations, available chart history,
weather-zone boundaries, fire-danger classifications, and map notices into four
gold Delta tables in one Microsoft Fabric lakehouse.

Follow the [Fabric deployment and GitHub Copilot handoff](docs/HANDOFF.md) to
deploy into your own capacity-backed workspace and continue development.
The source is portable; this repository contains no credentials, deployment-specific
workspace IDs, generated notebooks, or downloaded source captures.

Use one schema-enabled lakehouse named `maine_fire_weather` and a Spark notebook
named `Ingest Maine Fire Weather`. The intended daily refresh times are 09:30,
13:30, and 17:30 Maine local time. Configure the schedule in your target workspace
after testing; GitHub does not provision Fabric items or copy schedules.

## Gold tables

The approved expanded scope uses four tables in the same lakehouse, not four lakehouses.

| Table | Contents | Deduplication key |
|---|---|---|
| `dbo.gold_station_observations` | Latest readings for every station and available daily chart history | Source, source ID, observation key |
| `dbo.gold_zone_boundaries` | Versioned complete GeoJSON features, geometry, properties, bounds, and map label points | Zone ID, boundary hash |
| `dbo.gold_zone_fire_danger` | Zone classifications with source codes, labels, colors, timestamps, and boundary references | Zone ID, source timestamp, payload hash |
| `dbo.gold_map_notices` | Source notices and complete map legend snapshots | Snapshot hash |

The first successful Fabric execution persisted 172 station/history rows, 12 boundaries,
12 danger rows, and one notice/legend snapshot. It covered all 17 registered stations.
These are verification counts, not fixed limits; registries are rediscovered on every refresh.

Verification completed:

* 25 local tests passed; Ruff and Python compilation checks passed.
* Initial Fabric ingestion and acceptance jobs completed on December 1, 2026.
* Replay preserved all four table counts and verified the stored source values.
* Injected station failure preserved Delta version 1 for every gold table.
* Independent persisted validation confirmed 17 stations and 12 zones.
* Table counts were independently checked in persisted Delta logs through OneLake.
* At verification time, the SQL analytics endpoint had not exposed the tables.
  Fabric Spark and OneLake verification succeeded; SQL visibility was not demonstrated.

These are historical results from the original deployment, not a guarantee of
current source availability or successful deployment in another workspace.

## Sources and limitations

The collector uses only the public endpoints used by
[Maine Forest Service Station Status](https://mainefireweather.org/):

* Station and map registries, `php/get-stations.php`.
* Every registered `station.php?station=...` page's embedded JSON data.
* Every station's `chartdata.php?source_id=...` history.
* Complete `files/MaineWeatherZones.json` GeoJSON.
* Public class-day and update-notice feeds used by the map.
* Map JavaScript for zone label coordinates and authoritative classification ordering.

Raw public JSON, full zone GeoJSON, map display logic, normalized JSONL, and per-run
coverage manifests are retained under `Files/maine_fire/runs/<run_id>` in OneLake.
Local source downloads go into the ignored `data` directory.
The collector does not download third-party basemap tiles, personal contact details,
subscription data, or unrelated administrative content.

The initial history boundary is November 1, 2026. Twelve stations currently expose
only an October 1, 2025 latest observation and no populated chart history.
Their latest observations remain included and flagged; missing daily values are never invented.
Five stations currently supply chart history.
Every manifest lists requested dates, missing dates, populated history fields, and conflicts per station.
Historical daily chart points and timestamped current observations have different keys and granularity.

Overlapping chart windows sometimes disagree. The deterministic preference is
week over month over year, separately for each populated metric.
Alternative values and selected windows remain in JSON columns and original captures.
Historical station metadata/status is the metadata observed at collection, not reconstructed past status.

Source observation timestamps have no verified offset. Their original strings and dates are retained;
UTC observation timestamps stay null rather than guessing a timezone.
Collection timestamps are UTC. Page generation and map-update times are not observation times.
All stations are included even when the source registry says offline.
True zero measurements remain zero; absent measurements remain null.

Zone polygons retain holes and MultiPolygon islands.
Danger code and label distinguish classifications sharing the same display color.
Map snapshots accumulate from deployment onward; no historical fire-danger map feed was verified.
Weather-zone boundaries are not municipal or station-service-area boundaries.
This is a research/data integration feed, not an operational fire warning system.
Use official Maine Forest Service guidance for current safety decisions.

## Running and testing locally

[maine_fire.py](maine_fire.py) uses the Python standard library.
Windows additionally needs `tzdata` for the Maine timezone.

```powershell
uv sync --group dev
uv run python maine_fire.py --start-date 2026-11-01 --output data
uv run pytest -q
uv run ruff check maine_fire.py fabric_runtime.py build_notebook.py tests
```

In the development environment, package downloads were blocked by TLS handshake failures.
Tests used the already-installed Python, pytest, Ruff, tzdata, and nbformat instead.
No stale lockfile is supplied. Run `uv sync` on a machine with working package registry access
to resolve the declared dependencies.

## Updating the Fabric notebook

[build_notebook.py](build_notebook.py) embeds the tested collector and runtime into a self-contained
notebook using the `nbformat` library; Fabric already supplies Spark and Delta dependencies.

```powershell
uv run python build_notebook.py --workspace-id <YOUR_WORKSPACE_ID> --lakehouse-id <YOUR_LAKEHOUSE_ID>
```

Replace the angle-bracket placeholders with your own GUIDs before running.
Run the builder from the repository root. See the [handoff guide](docs/HANDOFF.md)
for copy-pasteable PowerShell commands and Fabric portal import steps.

Deploy the generated `build/notebook-content.ipynb` using the Fabric item Update Definition API
with format `ipynb`, or use the generated `build/definition.json` envelope.
The native Python source is also generated, but native-format deployment returned an empty
notebook in this environment. Use the validated `ipynb` artifact.
Always retrieve the saved definition and verify its three cells and default lakehouse
before execution. A successful empty-notebook job does not prove ingestion.

Notebook parameters:

| Parameter | Default | Purpose |
|---|---|---|
| `mode` | `incremental` | Scheduled collection with a 35-day overlap; first run backfills |
| `start_date` | `2026-11-01` | Earliest requested history date |
| `fail_station` | Empty | Station source ID for an explicit failure test |

Other modes are `backfill`, `validate`, `replay`, `failure_test`, and `acceptance_test`.
The acceptance suite replays the previous capture, verifies unchanged row counts and source values,
injects a station failure and verifies unchanged Delta versions, then independently validates persisted data.
Run test modes manually, never as the recurring schedule.

Example on-demand notebook execution data:

```json
{"parameters":{"mode":{"value":"acceptance_test","type":"string"}}}
```

## Publication and recovery

[fabric_runtime.py](fabric_runtime.py) stages and validates every station and map input
before the first gold write. Source failures are retried with bounded backoff;
an exhausted fetch or invalid input fails the run without publishing staged data.
Delta merges preserve first collection time and do not replace populated measurements with nulls.

Each table merge is atomic, but the four merges are not one transaction.
Run only one ingestion/test execution at a time; do not overlap manual runs and scheduled jobs.
There is no distributed cross-table lock.
If a later merge fails, some latest table versions can already have changed.
The previous successful publication manifest remains the consumer checkpoint.
After correcting the error, rerun ingestion; key-based merges safely retry completed tables.

`Files/maine_fire/latest_success.json` records the successful capture, coverage, and exact
Delta version for every table. For a consistent completed publication across tables,
read those versions instead of independently reading the latest table versions:

```python
import json
from pathlib import Path

manifest = json.loads(
    Path("/lakehouse/default/Files/maine_fire/latest_success.json").read_text()
)
tables = {
    name: spark.sql(f"SELECT * FROM dbo.{name} VERSION AS OF {int(version)}")
    for name, version in manifest["delta_versions"].items()
}
```

Keep the manifest's Delta versions available when applying retention or VACUUM policies.
Do not delete raw captures before the required audit/history retention period.
Monitor notebook run history and the dates/run IDs in `latest_success.json` and `validation.json`;
an unchanged checkpoint after a scheduled time requires investigation.
Additional test evidence is written to `replay_test.json`, `failure_test.json`,
and `acceptance_test.json` under the same OneLake folder.

## License and attribution

The original collector, runtime, builder, tests, and documentation are available
under the [MIT license](LICENSE).
Maine Forest Service data, boundary geometry, map content, and third-party assets
remain subject to their own terms; the code license does not relicense those materials.
Review the source site's terms and access policies before deploying or redistributing data.
