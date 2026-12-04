"""Collect public Maine fire-weather station, history, and map datasets.

Usage:
    python maine_fire.py --output data --start-date 2026-11-01
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import math
import re
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Callable
from urllib.error import HTTPError, URLError
from urllib.parse import urljoin
from urllib.request import Request, urlopen
from zoneinfo import ZoneInfo

BASE = "https://mainefireweather.org/"
REGISTRY = "php/get-stations.php?level=all&flag=stations&client=1"
BOUNDARIES = "files/MaineWeatherZones.json"
DANGER = "admin/php/get-content.php?content=class-days&which=map"
NOTICES = "admin/php/get-content.php?content=updatelog"
WEATHER = {
    "dry_temp": "temperature_f", "temp_max": "temperature_max_f",
    "temp_min": "temperature_min_f", "rh": "relative_humidity_pct",
    "rh_max": "relative_humidity_max_pct", "rh_min": "relative_humidity_min_pct",
    "wind_sp": "wind_speed_mph", "pp_amt": "rainfall_24h_in",
}
FIRE = {
    "bi": "burning_index", "kbdi": "kbdi", "erc": "energy_release_component",
    "fm1": "fuel_moisture_1h_pct", "fm10": "fuel_moisture_10h_pct",
    "fm100": "fuel_moisture_100h_pct", "fm1000": "fuel_moisture_1000h_pct",
}
MEASURES = {**WEATHER, **FIRE}
LOGGER = logging.getLogger(__name__)
Json = dict[str, object]


class SourceError(ValueError):
    """Public data failed validation; do not publish partial results."""


def compact(value: object) -> str:
    return json.dumps(value, ensure_ascii=True, sort_keys=True, separators=(",", ":"), allow_nan=False)


def digest(value: object) -> str:
    return hashlib.sha256(compact(value).encode()).hexdigest()


def object_value(value: object, label: str) -> Json:
    if not isinstance(value, dict):
        raise SourceError(f"{label} must be an object")
    return value


def numeric(value: object, label: str) -> float | None:
    if value is None:
        return None
    if isinstance(value, bool):
        raise SourceError(f"{label}: boolean is not a measurement")
    try:
        number = float(value)
    except (ValueError, TypeError) as exc:
        raise SourceError(f"{label}: invalid numeric value {value!r}") from exc
    if not math.isfinite(number):
        raise SourceError(f"{label}: nonfinite measurement")
    if ("humidity" in label or "moisture" in label) and not 0 <= number <= 100:
        raise SourceError(f"{label}: percentage outside 0..100")
    if label in ("wind_speed_mph", "rainfall_24h_in", "kbdi") and number < 0:
        raise SourceError(f"{label}: negative value")
    return number


def identifier(value: object, label: str) -> str:
    text = str(value)
    if not re.fullmatch(r"\d+", text):
        raise SourceError(f"Invalid {label}: {value!r}")
    return text


def parse_registry(value: object) -> list[Json]:
    if not isinstance(value, list) or not value:
        raise SourceError("Station registry must be a nonempty array")
    stations = []
    seen = set()
    for item in value:
        station = object_value(item, "station")
        for field in ("source_id", "station_id", "zoneid"):
            identifier(station.get(field), field)
        key = (station.get("source"), str(station["source_id"]))
        if key in seen:
            raise SourceError(f"Duplicate station: {key}")
        if not station.get("station_name") or not station.get("source"):
            raise SourceError("Station identity missing")
        lat = numeric(station.get("latitude"), "latitude")
        lon = numeric(station.get("longitude"), "longitude")
        if lat is None or lon is None or not (-90 <= lat <= 90 and -180 <= lon <= 180):
            raise SourceError(f"Invalid station coordinates: {key}")
        if station.get("online") not in (0, 1, "0", "1"):
            raise SourceError(f"Invalid online flag: {key}")
        seen.add(key)
        stations.append(station)
    return stations


def parse_station(page: str, station: Json) -> Json:
    match = re.search(r"\bvar\s+STA\s*=\s*", page)
    if not match:
        raise SourceError(f"STA payload missing: {station['source_id']}")
    try:
        data, _ = json.JSONDecoder().raw_decode(page[match.end():])
    except json.JSONDecodeError as exc:
        raise SourceError("Invalid STA JSON") from exc
    current = object_value(object_value(data, "STA").get("currentStation"), "currentStation")
    if str(current.get("source_id")) != str(station["source_id"]):
        raise SourceError("Station identity mismatch")
    object_value(current.get("weather"), "weather")
    object_value(current.get("firedanger"), "firedanger")
    return current


def chart_dates(labels: list[object], anchor: date) -> list[date]:
    """Resolve ordered yearless chart labels backwards from chart generation."""
    cursor = anchor
    result = []
    months = {name: index for index, name in enumerate(
        ("Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"), 1
    )}
    for label in reversed(labels):
        match = re.fullmatch(r"([A-Z][a-z]{2}) (\d{1,2})", str(label))
        if not match or match[1] not in months:
            raise SourceError(f"Unrecognized history label: {label!r}")
        candidates = []
        for year in range(cursor.year, cursor.year - 5, -1):
            try:
                candidate = date(year, months[match[1]], int(match[2]))
            except ValueError:
                continue
            if candidate <= cursor:
                candidates.append(candidate)
        if not candidates:
            raise SourceError(f"Cannot resolve chart date: {label}")
        resolved = max(candidates)
        if (cursor - resolved).days > 366:
            raise SourceError(f"Ambiguous chart date alignment: {label}")
        result.append(resolved)
        cursor = resolved - timedelta(days=1)
    dates = list(reversed(result))
    if len(dates) != len(set(dates)) or any(
        (b - a).days != 1 for a, b in zip(dates, dates[1:])
    ):
        raise SourceError("Chart labels are not consecutive unique calendar days")
    return dates


def parse_history(value: object, start: date, end: date) -> dict[date, Json]:
    chart = object_value(value, "chart")
    anchor = datetime.fromisoformat(str(chart["chartstamp"])).date()
    labels = object_value(chart.get("serieslabels"), "serieslabels")
    data = object_value(chart.get("seriesdata"), "seriesdata")
    merged: dict[date, Json] = {}
    for window in ("year", "month", "week"):
        window_labels = labels.get(window)
        series = data.get(window)
        if not isinstance(window_labels, list):
            raise SourceError(f"{window}: missing chart labels")
        if series == [] and window_labels == []:
            continue
        series = object_value(series, f"{window} series")
        dates = chart_dates(window_labels, anchor)
        for field, values in series.items():
            if not isinstance(values, list) or len(values) != len(dates):
                raise SourceError(f"{window}/{field}: series length mismatch")
            for day, value in zip(dates, values):
                if not start <= day <= end or value is None:
                    continue
                row = merged.setdefault(day, {})
                number = numeric(value, MEASURES.get(field, field))
                if field in row and row[field] != number:
                    conflicts = row.setdefault("_window_conflicts", [])
                    conflicts.append({"field": field, "previous": row[field], "selected": number, "selected_window": window})
                    LOGGER.warning("Source history windows disagree: %s/%s; selecting %s", day, field, window)
                row[field] = number
                row.setdefault("_selected_windows", {})[field] = window
    return merged


def strip_js_comments(script: str) -> str:
    return re.sub(r"/\*.*?\*/|//[^\n]*", "", script, flags=re.DOTALL)


def parse_legend(script: str) -> list[Json]:
    clean = strip_js_comments(script)
    ratings = re.search(r"\bratings:\s*\[([^\]]+)\]", clean)
    colors = re.search(r"\bcolors:\s*\{([^}]+)\}", clean)
    if not ratings or not colors:
        raise SourceError("Map rating/color contract changed")
    names = re.findall(r"'([a-z]+)'", ratings[1])
    palette = dict(re.findall(r"'([a-z]+)'\s*:\s*'(#[0-9A-Fa-f]{6})'", colors[1]))
    if not names or set(names) != set(palette):
        raise SourceError("Map rating/color coverage mismatch")
    return [
        {"danger_code": i, "danger_label": name, "color_hex": palette[name]}
        for i, name in enumerate(names)
    ]


def validate_geometry(geometry: Json) -> tuple[float, float, float, float]:
    kind = geometry.get("type")
    coordinates = geometry.get("coordinates")
    if kind not in ("Polygon", "MultiPolygon") or not isinstance(coordinates, list) or not coordinates:
        raise SourceError("Expected nonempty Polygon or MultiPolygon")
    polygons = [coordinates] if kind == "Polygon" else coordinates
    points = []
    for polygon in polygons:
        if not isinstance(polygon, list) or not polygon:
            raise SourceError("Empty polygon")
        for ring in polygon:
            if not isinstance(ring, list) or len(ring) < 4 or ring[0] != ring[-1]:
                raise SourceError("Polygon ring must be closed with at least four positions")
            for point in ring:
                if not isinstance(point, list) or len(point) < 2:
                    raise SourceError("Invalid polygon position")
                lon, lat = numeric(point[0], "longitude"), numeric(point[1], "latitude")
                if lon is None or lat is None or not (-180 <= lon <= 180 and -90 <= lat <= 90):
                    raise SourceError("Coordinate outside geographic bounds")
                points.append((lon, lat))
    return min(p[0] for p in points), min(p[1] for p in points), max(p[0] for p in points), max(p[1] for p in points)


class Client:
    """Paced public HTTPS client with bounded transient retries and raw capture."""

    def __init__(self, directory: Path, pause: float = 0.4) -> None:
        self.directory = directory
        self.pause = pause
        directory.mkdir(parents=True, exist_ok=True)

    def fetch(self, relative: str, filename: str, *, structured: bool = True) -> object:
        url = urljoin(BASE, relative)
        if not url.startswith(BASE):
            raise SourceError("Unexpected source host")
        for attempt in range(4):
            time.sleep(self.pause)
            try:
                request = Request(url, headers={"User-Agent": "MaineFireWeatherResearch/1.0", "Accept": "application/json,text/html,*/*"})
                with urlopen(request, timeout=45) as response:
                    if not response.url.startswith(BASE):
                        raise SourceError("Unexpected source redirect")
                    text = response.read().decode("utf-8-sig")
                result = json.loads(text) if structured else text
                # Station HTML contains third-party map scripts; capture its data only.
                if filename.endswith(".html"):
                    return result
                (self.directory / filename).write_text(text, encoding="utf-8")
                return result
            except HTTPError as exc:
                if exc.code not in (408, 429, 500, 502, 503, 504) or attempt == 3:
                    LOGGER.error("Source request failed: %s (%s)", relative, exc.code)
                    raise
                retry = exc.headers.get("Retry-After", "")
                delay = min(int(retry), 60) if retry.isdigit() else 2 ** (attempt + 1)
            except (URLError, TimeoutError, ConnectionError) as exc:
                if attempt == 3:
                    LOGGER.error("Source request exhausted retries: %s: %s", relative, exc)
                    raise
                delay = 2 ** (attempt + 1)
            LOGGER.warning("Retrying %s after %s seconds", relative, delay)
            time.sleep(delay)
        raise SourceError("Unreachable retry state")


def observation_row(station: Json, values: Json, day: date, timestamp: str | None,
                    start: date, collected: str, raw_path: str, run_id: str) -> Json:
    row: Json = {
        "source": station["source"], "source_id": str(station["source_id"]),
        "station_id": str(station["station_id"]), "station_name": station["station_name"],
        "zone_id": str(station["zoneid"]), "zone_name": station.get("name"),
        "latitude": numeric(station["latitude"], "latitude"),
        "longitude": numeric(station["longitude"], "longitude"),
        "fuel_model": station.get("fuel_model"), "comment": station.get("comment"),
        "observation_date": day.isoformat(), "observation_timestamp_raw": timestamp,
        "observation_timestamp_utc": None, "observation_timezone": "unverified",
        "observation_granularity": "timestamp" if timestamp else "day",
        "observation_key": f"timestamp:{timestamp}" if timestamp else f"date:{day.isoformat()}",
        "record_origin": "station_current" if timestamp else "chart_history",
        "is_older_latest_seed": timestamp is not None and day < start,
        "source_online": int(station["online"]),
        "source_status_diff_raw": numeric(station.get("diff"), "diff"),
        "source_url": urljoin(BASE, f"station.php?station={station['source_id']}"),
        "raw_path": raw_path, "first_collected_utc": collected,
        "last_collected_utc": collected, "run_id": run_id,
        "source_payload_json": compact(values), "payload_hash": digest(values),
        "history_conflicts_json": compact(values.get("_window_conflicts", [])),
        "history_selected_windows_json": compact(values.get("_selected_windows", {})),
        "observation_age_days_at_collection": (datetime.fromisoformat(collected).astimezone(ZoneInfo("America/New_York")).date() - day).days,
    }
    row["is_not_current_day_at_collection"] = row["observation_age_days_at_collection"] > 0
    for source_field, column in MEASURES.items():
        row[column] = numeric(values.get(source_field), column)
    return row


def collect(directory: Path, start: date, *, end: date | None = None,
            client_factory: Callable[[Path], Client] = Client,
            fail_station: str = "", seed_start: date | None = None) -> dict[str, object]:
    """Collect and validate all inputs before returning any publishable rows."""
    now = datetime.now(timezone.utc)
    end = end or now.astimezone(ZoneInfo("America/New_York")).date()
    if start > end:
        raise SourceError("start-date must not follow end-date")
    run_id = uuid.uuid4().hex
    root = directory / run_id
    root.mkdir(parents=True)
    collected = now.isoformat()
    client = client_factory(root)
    manifest: dict[str, object] = {"run_id": run_id, "status": "collecting", "collected_utc": collected,
                                  "start_date": start.isoformat(), "end_date": end.isoformat()}
    try:
        stations = parse_registry(client.fetch(REGISTRY, "stations.json"))
        geo = object_value(client.fetch(BOUNDARIES, "MaineWeatherZones.geojson"), "GeoJSON")
        danger = object_value(client.fetch(DANGER, "danger.json"), "danger")
        notices = object_value(client.fetch(NOTICES, "notices.json"), "notices")
        legend = parse_legend(str(client.fetch("index.js", "map.js", structured=False)))
        map_stations = client.fetch("php/get-stations.php?level=all&flag=map&client=1", "map_stations.json")
        if geo.get("type") != "FeatureCollection" or not isinstance(geo.get("features"), list):
            raise SourceError("Expected a GeoJSON FeatureCollection")
        if danger.get("result") != "success":
            raise SourceError("Fire-danger source returned failure")
        classes = object_value(danger.get("classdays"), "classdays")
        stamp = str(danger["timestamp"])
        datetime.fromisoformat(stamp)
        boundary_rows = []
        danger_rows = []
        zones = set()
        clean_script = strip_js_comments((root / "map.js").read_text(encoding="utf-8"))
        centers = {zone: (float(lat), float(lon)) for zone, lat, lon in re.findall(
            r"JS\.zoneCenters\['(\d+)'\]\s*=\s*\{lat:\s*([-\d.]+),\s*lng:\s*([-\d.]+)", clean_script
        )}
        for feature in geo["features"]:
            feature = object_value(feature, "feature")
            properties = object_value(feature.get("properties"), "properties")
            zone = identifier(properties.get("name"), "zone")
            if zone in zones or zone not in classes:
                raise SourceError(f"Duplicate zone or missing danger rating: {zone}")
            zones.add(zone)
            geometry = object_value(feature.get("geometry"), "geometry")
            west, south, east, north = validate_geometry(geometry)
            code = int(identifier(classes[zone], "danger code"))
            if code >= len(legend):
                raise SourceError(f"Unknown danger code: {code}")
            boundary_hash = digest(feature)
            center = centers.get(zone)
            common = {"zone_id": zone, "first_collected_utc": collected, "last_collected_utc": collected, "run_id": run_id}
            boundary_rows.append({
                **common, "boundary_hash": boundary_hash, "geometry_type": geometry["type"],
                "geometry_geojson": compact(geometry), "feature_geojson": compact(feature),
                "properties_json": compact(properties), "west": west, "south": south, "east": east, "north": north,
                "label_latitude": center[0] if center else None, "label_longitude": center[1] if center else None,
                "source_url": urljoin(BASE, BOUNDARIES), "raw_path": str(root / "MaineWeatherZones.geojson"),
            })
            danger_rows.append({
                **common, **legend[code], "boundary_hash": boundary_hash, "source_timestamp_raw": stamp,
                "payload_hash": digest({"zone": zone, "rating": classes[zone], "timestamp": stamp}),
                "source_url": urljoin(BASE, DANGER), "raw_path": str(root / "danger.json"),
            })
        if zones != set(classes) or not zones:
            raise SourceError("Boundary/danger zone coverage mismatch")
        if {str(s["zoneid"]) for s in stations} - zones:
            raise SourceError("Station refers to an unknown map zone")
        map_ids = {str(s["source_id"]) for s in parse_registry(map_stations)}
        if map_ids != {str(s["source_id"]) for s in stations}:
            raise SourceError("Map and station registry coverage differ")
        observations = []
        coverage = []
        for station in stations:
            sid = str(station["source_id"])
            if sid == fail_station:
                raise SourceError(f"Injected station fetch failure: {sid}")
            current = parse_station(str(client.fetch(f"station.php?station={sid}", f"station_{sid}.html", structured=False)), station)
            (root / f"station_{sid}.json").write_text(compact(current), encoding="utf-8")
            weather = object_value(current["weather"], "weather")
            fire = object_value(current["firedanger"], "firedanger")
            timestamp = str(weather["timestamp"])
            observed = datetime.fromisoformat(timestamp)
            if observed.date() > end:
                raise SourceError(f"Future observation for station {sid}")
            values = {**weather, **fire}
            current_row = observation_row(station, values, observed.date(), timestamp, seed_start or start, collected, str(root / f"station_{sid}.json"), run_id)
            current_row["source_update_timestamp_raw"] = str(current.get("mapupdate", ""))
            observations.append(current_row)
            history = parse_history(client.fetch(f"chartdata.php?source_id={sid}", f"history_{sid}.json"), start, end)
            for day, measures in sorted(history.items()):
                row = observation_row(station, measures, day, None, start, collected, str(root / f"history_{sid}.json"), run_id)
                row["source_update_timestamp_raw"] = None
                observations.append(row)
            expected_days = (end - start).days + 1
            coverage.append({
                "source_id": sid, "station_name": station["station_name"],
                "latest_observation": timestamp, "source_online": int(station["online"]),
                "history_days_with_values": len(history), "requested_days": expected_days,
                "missing_dates": [(start + timedelta(days=n)).isoformat() for n in range(expected_days) if start + timedelta(days=n) not in history],
                "history_fields": sorted({key for values in history.values() for key in values if not key.startswith("_")}),
                "conflicting_window_days": sum(bool(v.get("_window_conflicts")) for v in history.values()),
            })
        notice_row = {
            "snapshot_hash": digest({"notices": notices, "legend": legend, "map_timestamp": stamp}),
            "source_timestamp_raw": stamp, "notices_json": compact(notices), "legend_json": compact(legend),
            "first_collected_utc": collected, "last_collected_utc": collected, "run_id": run_id,
            "source_url": urljoin(BASE, NOTICES), "raw_path": str(root / "notices.json"),
        }
        tables = {
            "gold_station_observations": observations, "gold_zone_boundaries": boundary_rows,
            "gold_zone_fire_danger": danger_rows, "gold_map_notices": [notice_row],
        }
        for name, rows in tables.items():
            (root / f"{name}.jsonl").write_text("".join(compact(row) + "\n" for row in rows), encoding="utf-8")
        manifest.update(status="validated", station_count=len(stations), zone_count=len(zones),
                        table_counts={name: len(rows) for name, rows in tables.items()}, coverage=coverage,
                        source_timestamp_timezone="unverified; raw timestamps retained",
                        historical_status="registry status and metadata observed at collection, not historical",
                        map_history="snapshots collected from deployment onward; no historical map feed verified",
                        raw_directory=str(root))
        (root / "manifest.json").write_text(compact(manifest), encoding="utf-8")
        return {"tables": tables, "manifest": manifest, "directory": root}
    except (SourceError, KeyError, ValueError, TypeError, OSError) as exc:
        LOGGER.exception("Collection failed; no tables are publishable")
        manifest.update(status="failed", error=f"{type(exc).__name__}: {exc}")
        (root / "manifest.json").write_text(compact(manifest), encoding="utf-8")
        raise


def create_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, default=Path("data"))
    parser.add_argument("--start-date", type=date.fromisoformat, default=date(2026, 11, 1))
    return parser


def main() -> int:
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    args = create_parser().parse_args()
    result = collect(args.output, args.start_date)
    manifest = result["manifest"]
    print(compact({key: manifest[key] for key in ("run_id", "status", "station_count", "zone_count", "table_counts", "raw_directory")}))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
