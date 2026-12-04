"""Fabric notebook collection, typed Delta merges, and persistent validation."""

from __future__ import annotations

import json
import logging
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import TYPE_CHECKING

from maine_fire import MEASURES, SourceError, collect, compact

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

KEYS = {
    "gold_station_observations": ("source", "source_id", "observation_key"),
    "gold_zone_boundaries": ("zone_id", "boundary_hash"),
    "gold_zone_fire_danger": ("zone_id", "source_timestamp_raw", "payload_hash"),
    "gold_map_notices": ("snapshot_hash",),
}
DOUBLES = set(MEASURES.values()) | {
    "latitude", "longitude", "source_status_diff_raw", "west", "south", "east", "north",
    "label_latitude", "label_longitude",
}
BOOLEANS = {"is_older_latest_seed", "is_not_current_day_at_collection"}
INTEGERS = {"source_online", "observation_age_days_at_collection", "danger_code"}
TIMESTAMPS = {"first_collected_utc", "last_collected_utc", "observation_timestamp_utc"}
ROOT = Path("/lakehouse/default/Files/maine_fire")


def validate_persisted(spark: SparkSession, manifest: dict | None = None) -> dict[str, object]:
    """Read persisted tables and compare to the last successful source capture."""
    if manifest is None:
        manifest_path = ROOT / "latest_success.json"
        if not manifest_path.exists():
            raise SourceError("No completed publication manifest")
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    directory = Path(manifest["raw_directory"])
    results: dict[str, object] = {}
    for name, keys in KEYS.items():
        version = int(manifest["delta_versions"][name])
        df = spark.sql(f"SELECT * FROM dbo.{name} VERSION AS OF {version}")
        if df.groupBy(*keys).count().filter("count > 1").limit(1).count():
            raise SourceError(f"Duplicate persisted keys: {name}")
        source_rows = [json.loads(line) for line in (directory / f"{name}.jsonl").read_text(encoding="utf-8").splitlines()]
        persisted = {tuple(str(row[k]) for k in keys): row.asDict() for row in df.collect()}
        for expected in source_rows:
            key = tuple(str(expected[k]) for k in keys)
            actual = persisted.get(key)
            if actual is None:
                raise SourceError(f"Missing persisted row: {name}/{key}")
            for column, value in expected.items():
                if value is None:
                    continue
                if column in TIMESTAMPS:
                    expected_time = datetime.fromisoformat(value).astimezone(timezone.utc).replace(tzinfo=None)
                    if column == "first_collected_utc":
                        if actual[column] is None or actual[column] > expected_time:
                            raise SourceError(f"Invalid first collection time: {name}/{key}")
                    elif actual[column] != expected_time:
                        raise SourceError(f"Persisted timestamp mismatch: {name}/{key}/{column}")
                    continue
                if column == "observation_date":
                    value = date.fromisoformat(value)
                if actual[column] != value:
                    raise SourceError(f"Persisted value mismatch: {name}/{key}/{column}")
        results[name] = {"total_rows": df.count(), "verified_source_rows": len(source_rows)}
    station_df = spark.sql(
        "SELECT * FROM dbo.gold_station_observations VERSION AS OF "
        + str(int(manifest["delta_versions"]["gold_station_observations"]))
    )
    actual_stations = {row.source_id for row in station_df.select("source_id").distinct().collect()}
    expected_stations = {str(s["source_id"]) for s in manifest["coverage"]}
    if not expected_stations <= actual_stations:
        raise SourceError("Persisted station coverage incomplete")
    results["station_count"] = len(expected_stations)
    results["zone_count"] = manifest["zone_count"]
    results["publication_run_id"] = manifest["run_id"]
    return results


def run(spark: SparkSession, *, mode: str = "incremental", start_date: str = "2026-11-01",
        fail_station: str = "") -> dict[str, object]:
    """Execute in a schema-enabled default lakehouse, never a standalone Spark app."""
    from delta.tables import DeltaTable
    from pyspark.sql.types import (
        BooleanType, DateType, DoubleType, IntegerType, StringType, StructField,
        StructType, TimestampType,
    )

    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    ROOT.mkdir(parents=True, exist_ok=True)
    if mode == "acceptance_test":
        saved = json.loads((ROOT / "latest_success.json").read_text(encoding="utf-8"))
        evidence = {
            "replay": run(spark, mode="replay", start_date=start_date),
            "failure": run(spark, mode="failure_test", start_date=start_date,
                           fail_station=str(saved["coverage"][0]["source_id"])),
            "validation": run(spark, mode="validate", start_date=start_date),
        }
        (ROOT / "acceptance_test.json").write_text(compact(evidence), encoding="utf-8")
        print(compact(evidence))
        return evidence
    if mode == "validate":
        result = validate_persisted(spark)
        (ROOT / "validation.json").write_text(compact(result), encoding="utf-8")
        print(compact(result))
        return result
    if mode not in ("incremental", "backfill", "failure_test", "replay"):
        raise SourceError(f"Unknown notebook mode: {mode}")
    table_exists = {name: spark.catalog.tableExists(f"dbo.{name}") for name in KEYS}
    if mode in ("failure_test", "replay") and not all(table_exists.values()):
        raise SourceError("Test requires an existing successful load")
    versions_before = {
        name: int(DeltaTable.forName(spark, f"dbo.{name}").history(1).select("version").first()[0])
        for name, exists in table_exists.items() if exists
    }
    configured_start = date.fromisoformat(start_date)
    start = configured_start
    latest = ROOT / "latest_success.json"
    if mode == "incremental" and latest.exists():
        last = json.loads(latest.read_text(encoding="utf-8"))
        start = max(configured_start, date.fromisoformat(last["end_date"]) - timedelta(days=35))
    result = None
    try:
        if mode == "replay":
            saved = json.loads(latest.read_text(encoding="utf-8"))
            directory = Path(saved["raw_directory"])
            result = {"manifest": saved, "directory": directory, "tables": {
                name: [json.loads(line) for line in (directory / f"{name}.jsonl").read_text(encoding="utf-8").splitlines()]
                for name in KEYS
            }}
        else:
            result = collect(ROOT / "runs", start, fail_station=fail_station, seed_start=configured_start)
    except SourceError as exc:
        if mode != "failure_test" or not str(exc).startswith("Injected station fetch failure:"):
            raise
        versions_after = {
            name: int(DeltaTable.forName(spark, f"dbo.{name}").history(1).select("version").first()[0])
            for name in KEYS
        }
        if versions_after != versions_before:
            raise SourceError("Failure test changed gold tables") from exc
        evidence = {"status": "passed", "test": "injected_station_failure", "unchanged_versions": versions_after}
        (ROOT / "failure_test.json").write_text(compact(evidence), encoding="utf-8")
        print(compact(evidence))
        return evidence
    if mode == "failure_test":
        raise SourceError("Failure injection did not execute; refusing to publish")
    manifest = result["manifest"]
    directory = result["directory"]
    tables = result["tables"]
    source_frames = {}
    counts_before = {name: spark.table(f"dbo.{name}").count() for name in KEYS} if mode == "replay" else None
    for name, rows in tables.items():
        fields = []
        for column in rows[0]:
            kind = (
                DoubleType() if column in DOUBLES else BooleanType() if column in BOOLEANS else
                IntegerType() if column in INTEGERS else TimestampType() if column in TIMESTAMPS else
                DateType() if column == "observation_date" else StringType()
            )
            fields.append(StructField(column, kind, True))
        frame = spark.read.schema(StructType(fields)).json(
            f"Files/maine_fire/runs/{manifest['run_id']}/{name}.jsonl"
        )
        if frame.count() != len(rows):
            raise SourceError(f"Staging row count mismatch: {name}")
        required = list(KEYS[name]) + ["first_collected_utc", "last_collected_utc"]
        if name == "gold_station_observations":
            required.append("observation_date")
        if frame.filter(" OR ".join(f"`{key}` IS NULL" for key in required)).limit(1).count():
            raise SourceError(f"Invalid staged key or timestamp: {name}")
        if frame.groupBy(*KEYS[name]).count().filter("count > 1").limit(1).count():
            raise SourceError(f"Duplicate staged keys: {name}")
        source_frames[name] = frame
    # All source fetches and all staging validations finish before the first merge.
    manifest["status"] = "publishing"
    (directory / "manifest.json").write_text(compact(manifest), encoding="utf-8")
    for name, frame in source_frames.items():
        table = f"dbo.{name}"
        if not table_exists[name]:
            frame.coalesce(1).write.format("delta").mode("errorifexists").saveAsTable(table)
        else:
            delta = DeltaTable.forName(spark, table)
            condition = " AND ".join(f"t.`{key}` = s.`{key}`" for key in KEYS[name])
            updates = {
                column: f"coalesce(s.`{column}`, t.`{column}`)"
                for column in frame.columns if column not in (*KEYS[name], "first_collected_utc")
            }
            delta.alias("t").merge(frame.alias("s"), condition).whenMatchedUpdate(
                condition="s.last_collected_utc >= t.last_collected_utc", set=updates
            ).whenNotMatchedInsertAll().execute()
    versions = {
        name: int(DeltaTable.forName(spark, f"dbo.{name}").history(1).select("version").first()[0])
        for name in KEYS
    }
    manifest.update(status="completed", completed_utc=datetime.now(timezone.utc).isoformat(),
                    delta_versions=versions, versions_before=versions_before)
    (directory / "manifest.json").write_text(compact(manifest), encoding="utf-8")
    if latest.exists():
        previous = json.loads(latest.read_text(encoding="utf-8"))
        if previous["collected_utc"] > manifest["collected_utc"]:
            raise SourceError("Newer publication already completed; refusing to replace manifest")
    evidence = validate_persisted(spark, manifest)
    if mode == "replay":
        counts_after = {name: evidence[name]["total_rows"] for name in KEYS}
        if counts_before != counts_after:
            raise SourceError("Replay changed gold row counts")
        (ROOT / "replay_test.json").write_text(compact({
            "status": "passed", "counts_before": counts_before, "counts_after": counts_after,
            "verified_values": evidence,
        }), encoding="utf-8")
    latest.write_text(compact(manifest), encoding="utf-8")
    (ROOT / "validation.json").write_text(compact(evidence), encoding="utf-8")
    print(compact(evidence))
    return evidence
