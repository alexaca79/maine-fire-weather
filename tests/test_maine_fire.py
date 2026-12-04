"""Contract tests for station coverage, chart alignment, and map preservation."""

import json
from datetime import date
from pathlib import Path

import pytest

from maine_fire import (
    BOUNDARIES, DANGER, NOTICES, REGISTRY, Client, SourceError, chart_dates, collect,
    numeric, observation_row, parse_history, parse_legend, parse_registry,
    parse_station, validate_geometry,
)


@pytest.fixture
def station() -> dict:
    return {
        "station_id": "36", "station_name": "Turner Brook", "source": "FEMS",
        "source_id": "172501", "zoneid": "1", "name": "Zone 1", "latitude": "46.2972",
        "longitude": "-69.8469", "fuel_model": "16Y1P", "comment": "", "diff": 133200, "online": 0,
    }


@pytest.fixture
def chart() -> dict:
    return {"chartstamp": "2026-12-01 14:00:00",
            "serieslabels": {"year": [], "month": ["Nov 30", "Dec 1"], "week": []},
            "seriesdata": {"year": [], "month": {"dry_temp": [35, None], "rh": [100, None]}, "week": []}}


@pytest.mark.parametrize(("labels", "anchor", "expected"), [
    (["Dec 31", "Jan 1"], date(2027, 1, 1), [date(2026, 12, 31), date(2027, 1, 1)]),
    (["Feb 28", "Feb 29", "Mar 1"], date(2024, 3, 1),
     [date(2024, 2, 28), date(2024, 2, 29), date(2024, 3, 1)]),
])
def test_given_yearless_labels_when_resolved_then_rollovers_are_correct(labels, anchor, expected):
    assert chart_dates(labels, anchor) == expected


@pytest.mark.parametrize("labels", [["Nonsense"], ["Feb 29", "Mar 1"], ["Nov 1", "Nov 1"]])
def test_given_ambiguous_labels_when_resolved_then_raises(labels):
    with pytest.raises(SourceError):
        chart_dates(labels, date(2026, 12, 1))


def test_given_offline_station_when_registry_parsed_then_included(station):
    assert parse_registry([station]) == [station]


def test_given_duplicate_station_when_registry_parsed_then_raises(station):
    with pytest.raises(SourceError, match="Duplicate station"):
        parse_registry([station, station])


def test_given_missing_coordinates_when_registry_parsed_then_raises(station):
    station["latitude"] = None

    with pytest.raises(SourceError, match="coordinates"):
        parse_registry([station])


def test_given_wrong_station_when_payload_parsed_then_raises(station):
    page = 'var STA = {"currentStation":{"source_id":999,"weather":{},"firedanger":{}}};'

    with pytest.raises(SourceError, match="identity mismatch"):
        parse_station(page, station)


def test_given_script_suffix_when_payload_parsed_then_only_json_is_read(station):
    current = {"source_id": station["source_id"], "weather": {}, "firedanger": {}}
    page = "var STA = " + json.dumps({"currentStation": current}) + "; throw Error('not executed');"

    assert parse_station(page, station) == current


def test_given_null_history_when_parsed_then_no_fabricated_values(chart):
    rows = parse_history(chart, date(2026, 11, 1), date(2026, 12, 1))

    assert set(rows) == {date(2026, 11, 30)}


def test_given_misaligned_series_when_parsed_then_raises(chart):
    chart["seriesdata"]["month"]["rh"].append(20)

    with pytest.raises(SourceError, match="length mismatch"):
        parse_history(chart, date(2026, 11, 1), date(2026, 12, 1))


def test_given_overlapping_windows_when_disagree_then_preserves_conflict_and_precedence(chart):
    chart["serieslabels"]["week"] = ["Nov 30", "Dec 1"]
    chart["seriesdata"]["week"] = {"dry_temp": [36, None]}

    row = parse_history(chart, date(2026, 11, 1), date(2026, 12, 1))[date(2026, 11, 30)]

    assert row["dry_temp"] == 36
    assert row["_window_conflicts"] == [
        {"field": "dry_temp", "previous": 35.0, "selected": 36.0, "selected_window": "week"}
    ]


def test_given_empty_history_when_parsed_then_returns_no_points():
    chart = {"chartstamp": "2026-12-01 14:00:00",
             "serieslabels": {w: [] for w in ("year", "month", "week")},
             "seriesdata": {w: [] for w in ("year", "month", "week")}}

    assert parse_history(chart, date(2026, 11, 1), date(2026, 12, 1)) == {}


def test_given_old_current_reading_when_normalized_then_seed_and_staleness_are_explicit(station):
    row = observation_row(station, {"pp_amt": 0, "kbdi": None}, date(2025, 10, 1),
                          "2025-10-01 13:00:00", date(2026, 11, 1),
                          "2026-12-01T19:00:00+00:00", "source.json", "run1")

    assert (row["rainfall_24h_in"], row["kbdi"], row["is_older_latest_seed"],
            row["source_online"], row["observation_timestamp_utc"]) == (0, None, True, 0, None)


@pytest.mark.parametrize("value", [True, float("nan"), float("inf"), "not a number"])
def test_given_invalid_measurement_when_normalized_then_raises(value):
    with pytest.raises(SourceError):
        numeric(value, "temperature_f")


def test_given_polygon_with_hole_when_validated_then_hole_is_preserved():
    geometry = {"type": "Polygon", "coordinates": [
        [[-70, 44], [-69, 44], [-69, 45], [-70, 44]],
        [[-69.8, 44.1], [-69.7, 44.1], [-69.7, 44.2], [-69.8, 44.1]],
    ]}
    before = json.dumps(geometry)

    assert validate_geometry(geometry) == (-70, 44, -69, 45)
    assert json.dumps(geometry) == before


def test_given_open_ring_when_validated_then_raises():
    geometry = {"type": "Polygon", "coordinates": [[[-70, 44], [-69, 44], [-69, 45], [-70, 45]]]}

    with pytest.raises(SourceError, match="closed"):
        validate_geometry(geometry)


def test_given_same_color_for_unknown_and_low_when_parsed_then_distinct_codes_remain():
    script = "ratings: ['unknown','low'], colors: {/* 'unknown':'#000000', */'unknown':'#259A5C','low':'#259A5C'}"

    assert parse_legend(script) == [
        {"danger_code": 0, "danger_label": "unknown", "color_hex": "#259A5C"},
        {"danger_code": 1, "danger_label": "low", "color_hex": "#259A5C"},
    ]


def test_given_station_fetch_failure_when_collecting_then_no_publishable_tables(tmp_path, station):
    class FakeClient:
        def __init__(self, directory: Path):
            self.directory = directory

        def fetch(self, relative, filename, *, structured=True):
            if relative == REGISTRY:
                return [station]
            if relative == BOUNDARIES:
                return {"type": "FeatureCollection", "features": [
                    {"type": "Feature", "properties": {"name": "1"},
                     "geometry": {"type": "Polygon", "coordinates": [[[-70, 44], [-69, 44], [-69, 45], [-70, 44]]]}}
                ]}
            if relative == DANGER:
                return {"result": "success", "classdays": {"1": "0"}, "timestamp": "2026-12-01 08:00:00"}
            if relative == NOTICES:
                return {"alert": ""}
            if relative == "index.js":
                script = "ratings:['low'], colors:{'low':'#259A5C'}"
                (self.directory / filename).write_text(script)
                return script
            if relative.startswith("php/get-stations"):
                return [station]
            raise OSError("station endpoint unavailable")

    with pytest.raises(OSError, match="unavailable"):
        collect(tmp_path, date(2026, 11, 1), client_factory=FakeClient)

    manifests = list(tmp_path.glob("*\\manifest.json"))
    assert len(manifests) == 1
    assert json.loads(manifests[0].read_text())["status"] == "failed"
    assert not list(tmp_path.glob("*\\gold*.jsonl"))


def test_given_transient_http_error_when_fetching_then_retries(tmp_path, monkeypatch):
    from urllib.error import HTTPError
    import maine_fire

    calls = []

    class Response:
        url = "https://mainefireweather.org/example"

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def read(self):
            return b'{"ok":true}'

    def request(*args, **kwargs):
        calls.append(1)
        if len(calls) == 1:
            raise HTTPError(Response.url, 503, "temporary", {}, None)
        return Response()

    monkeypatch.setattr(maine_fire, "urlopen", request)
    monkeypatch.setattr(maine_fire.time, "sleep", lambda _: None)

    assert Client(tmp_path).fetch("example", "example.json") == {"ok": True}
    assert len(calls) == 2
