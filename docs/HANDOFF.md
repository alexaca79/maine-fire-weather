---
title: Fabric deployment and GitHub Copilot handoff
description: Deploy the Maine fire weather collector into your own workspace and continue development with GitHub Copilot.
---

## What you are deploying

The Python collector discovers every station on
[Maine Forest Service Station Status](https://mainefireweather.org/) each run,
including offline stations. It collects available station history, full weather-zone
GeoJSON, zone fire-danger classifications, and map notices and legends.

One Fabric Spark notebook writes four gold Delta tables in one schema-enabled
lakehouse. No warehouse, second lakehouse, paid source API, or embedded credentials
are required. Raw captures and coverage manifests stay in that lakehouse's Files area.

The original deployment passed an ingestion run, replay/deduplication test, and
injected station-failure test on December 1, 2026. Its capture covered 17 stations
and 12 zones. These are historical observations, not hardcoded station limits.
Repeat the tests in your own workspace.

## Prerequisites

* An existing Fabric capacity enabled for Spark workloads
* Permission to create or use a capacity-backed workspace and create its lakehouse
  and notebook; arrange capacity assignment with an administrator if needed
* A runtime and tenant/network policy that allow public HTTPS access to
  `mainefireweather.org`
* Python 3.11 or later, Git, and [uv](https://docs.astral.sh/uv/getting-started/installation/)
  on your development computer
* VS Code with the Python, Jupyter, and GitHub Copilot extensions for local development
* An account permitted to use GitHub Copilot; Copilot is optional for running the collector

Review the source site's terms and collection policies. The MIT license covers
the original code, not source data or third-party map assets.
This project is not an operational fire warning system.

## 1. Clone and validate locally

Run these commands in PowerShell:

```powershell
git clone https://github.com/alexaca79/maine-fire-weather.git
Set-Location maine-fire-weather
uv sync --group dev
uv run pytest -q
uv run ruff check maine_fire.py fabric_runtime.py build_notebook.py tests
```

The local suite checks parsing, date alignment, missing values, station coverage,
geometry preservation, retry behavior, failure handling, and notebook generation.
It does not replace the Spark/Delta tests in Fabric.

An optional local collection writes JSON and JSONL, not Delta tables:

```powershell
uv run python maine_fire.py --start-date 2026-11-01 --output data
```

Do not run repeated live collections while developing parsers; use the local tests.
Resolve certificate/package access errors through your normal IT process, without
disabling TLS verification. The repository has no pinned lockfile; resolve and
review dependencies in your environment.

## 2. Create the target Fabric items

1. In Fabric, create a workspace or select an approved existing one. Assign it to
   your existing Fabric capacity. Do not provision another capacity for this project.
2. Create one lakehouse named `maine_fire_weather` with lakehouse schemas enabled.
   The runtime writes to the `dbo` schema.
3. Record the workspace ID and lakehouse item ID from their portal URLs.
   Keep environment-specific IDs in your own deployment records, not public commits.
4. Choose the supported Fabric Spark runtime used by your team. Fabric supplies
   Spark and Delta; do not install local `pyspark` or `delta-spark` wheels into the notebook.

## 3. Build and import the notebook

From the cloned repository root, replace the two values below with your target GUIDs:

```powershell
$workspaceId = "YOUR-WORKSPACE-GUID"
$lakehouseId = "YOUR-LAKEHOUSE-GUID"
uv run python build_notebook.py --workspace-id $workspaceId --lakehouse-id $lakehouseId
```

The builder creates three ignored artifacts under `build`:

* `notebook-content.ipynb`, the self-contained notebook to import
* `definition.json`, an InlineBase64 envelope for the Fabric item definition API
* `notebook-content.py`, a native-format alternative not used for the validated deployment

In the Fabric workspace, use **Import notebook** to upload `notebook-content.ipynb`.
Rename it to `Ingest Maine Fire Weather`. Select **PySpark (Python)** if prompted.
In its Lakehouse explorer, add your `maine_fire_weather` lakehouse and pin it as
the default. Verify that it belongs to the target workspace. Restart any existing
Spark session after changing the default lakehouse.

Confirm that the imported notebook has three executable cells: parameters,
embedded modules, and the final `run(spark, ...)` call.
An empty notebook can complete successfully without ingesting anything.
Do not import the source modules as separate notebooks.

The builder embeds copies of both Python modules. Pulling new GitHub commits does
not update the imported notebook. Rebuild and reimport or update its definition
after every source change, then verify the saved cells and default lakehouse.
Creating or connecting a Git repository does not itself configure Fabric Git integration.

## 4. Run and accept the target deployment

Keep scheduling disabled during these steps and allow only one run at a time.

1. Set the parameter cell to `mode = "backfill"` and `start_date = "2026-11-01"`,
   leaving `fail_station = ""`. Save and run all three cells.
   Choose a different start date only if your requirements call for it.
2. Check that the job succeeded and all four `dbo.gold_*` tables exist in the lakehouse.
3. Change only `mode` to `"acceptance_test"`, save, and run all cells again.
   This requires the first successful load and its raw captures.
4. Inspect the returned evidence and the following files under
   `Files/maine_fire` in the lakehouse:
   `latest_success.json`, `validation.json`, `replay_test.json`,
   `failure_test.json`, and `acceptance_test.json`.
5. Confirm that replay preserves row counts, the injected station failure leaves
   every table version unchanged, and persisted validation covers every station
   and zone in the current capture.
6. Restore `mode = "incremental"` and `fail_station = ""`, save, and run once
   successfully before scheduling.

Use a separate validation notebook attached to the same lakehouse for these
Spark SQL checks, or run equivalent queries without changing the saved ingestion cells:

```sql
SELECT COUNT(*) AS rows, COUNT(DISTINCT source_id) AS stations
FROM dbo.gold_station_observations;

SELECT source, source_id, observation_key, COUNT(*) AS copies
FROM dbo.gold_station_observations
GROUP BY source, source_id, observation_key
HAVING COUNT(*) > 1;

SELECT COUNT(*) AS boundaries FROM dbo.gold_zone_boundaries;
SELECT COUNT(*) AS danger_snapshots FROM dbo.gold_zone_fire_danger;
SELECT COUNT(*) AS notice_snapshots FROM dbo.gold_map_notices;
```

The duplicate query must return no rows. Counts grow with available history and
snapshots; do not require the original deployment's exact counts.
Use `observation_granularity` to distinguish daily chart points from timestamped
current readings rather than treating them as duplicate station-day records.

Twelve stations in the original capture had only October 1, 2025 latest readings
and no populated chart history. Preserve those flagged records and inspect
`coverage` and `missing_dates` in the manifest. Never fill gaps with invented data.
Source observation offsets remain unverified; do not assume those timestamps are UTC.

## 5. Schedule three daily refreshes

In the notebook scheduler, configure a daily schedule for 09:30, 13:30, and 17:30
Maine local time. Select the Eastern timezone that observes daylight saving time
(`Eastern Standard Time` in Fabric API configuration). Do not use a fixed UTC
offset, and do not substitute the timezone of the person setting up the schedule.
If the portal requires separate schedules for the three times, create three daily
schedules with the same timezone.

Ensure that the scheduling identity has the required access to the notebook and
lakehouse. Scheduled notebooks run under the identity of the user who created or
last updated the schedule. Save the incremental parameters before enabling it.
Watch the first actual scheduled run and verify that `latest_success.json` advances.
An enabled schedule alone does not demonstrate a successful refresh.

Disable or avoid schedules during manual ingestion and acceptance tests. The
runtime has no distributed lock; do not run two instances against one lakehouse.

## 6. Continue development with GitHub Copilot

Open the clone in VS Code, sign into GitHub Copilot with your approved account,
and create a working branch:

```powershell
code .
git switch -c improve-maine-fire-weather
```

Ask Copilot to read these files before editing:

* [README.md](../README.md) for source contracts, limitations, and recovery
* [maine_fire.py](../maine_fire.py) for HTTPS collection and normalization
* [fabric_runtime.py](../fabric_runtime.py) for typed staging, merges, and validation
* [build_notebook.py](../build_notebook.py) for the self-contained notebook artifact
* [tests](../tests) for local contracts and synthetic fixtures

Example GitHub Copilot Chat prompts:

```text
Read README.md, docs/HANDOFF.md, maine_fire.py, fabric_runtime.py,
build_notebook.py, and tests. Explain the ingestion flow, merge keys,
timestamp limitations, and all-or-nothing source-fetch validation.
Do not change code or run a live collection yet.
```

```text
Help deploy this project into my Fabric test workspace with one schema-enabled
lakehouse. Ask me for the target IDs; never reuse IDs from another deployment.
Build the ipynb, verify three cells and default lakehouse binding, then guide
the backfill and acceptance_test runs before enabling incremental scheduling.
Do not provision capacity or publish changes without my approval.
```

```text
Implement [describe one change]. Preserve dynamic station discovery, offline
station inclusion, null versus zero values, geometry holes and islands,
composite deduplication keys, and failure-before-publication behavior.
Add focused synthetic tests, run pytest and Ruff, then rebuild the notebook.
Do not commit data, credentials, generated artifacts, or deployment IDs.
```

Review generated changes yourself. Validate locally, rebuild for your test
workspace, repeat the Fabric acceptance suite, and use a pull request before
updating the scheduled notebook. GitHub Copilot does not gain access to Fabric
from the repository; sign into approved Fabric tooling separately if using it.
Do not paste tokens, customer data, or sensitive run captures into public issues.

## Operations and known limits

All source requests and staging validations finish before the first gold merge.
Each table's Delta commit is atomic; the four tables are not one transaction.
For a consistent completed publication, read the versions recorded in
`latest_success.json`, using the example in [Publication and recovery](../README.md#publication-and-recovery).
Preserve referenced Delta versions and raw captures through your retention policy.

If a later merge fails, some tables may have newer uncheckpointed versions.
Investigate the failed job and rerun after fixing the cause; do not delete tables
or fabricate a successful manifest. Monitor run failures, source freshness,
coverage gaps, and publication timestamps.

If the SQL analytics endpoint does not expose a new table, first verify it with
Fabric Spark and confirm a successful publication, then investigate SQL metadata
synchronization and permissions. Do not rebuild or drop healthy Delta tables to
mask an endpoint visibility issue.

Useful references:

* [Fabric notebooks: import, lakehouse attachment, and execution identities](https://learn.microsoft.com/en-us/fabric/data-engineering/how-to-use-notebook)
* [GitHub Copilot in VS Code](https://code.visualstudio.com/docs/copilot/overview)
* [Repository license](../LICENSE)
