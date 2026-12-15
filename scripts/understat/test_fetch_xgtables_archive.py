"""Offline unit tests for fetch_xgtables_archive.py."""

from __future__ import annotations

from pathlib import Path

import pytest

import fetch_xgtables_archive as fxg


SAMPLE_INDEX = {
    "provider": "Understat",
    "series": "understat-locations-through-2025-26",
    "seasons": [
        {
            "league": "epl",
            "season": 2025,
            "downloads": {
                "fixtures.csv": "epl/2025/fixtures.csv",
                "shots.csv": "epl/2025/shots.csv",
                "appearances.csv": "epl/2025/appearances.csv",
                "standings.csv": "epl/2025/standings.csv",
                "players.csv": "epl/2025/players.csv",
            },
            "fixtures": 380,
            "shots": 9500,
            "players": 520,
        },
        {
            # Should be ignored automatically by MAX_ALLOWED_ARCHIVE_SEASON guardrail
            "league": "epl",
            "season": 2026,
            "downloads": {
                "standings.csv": "epl/2026/standings.csv",
            },
        },
    ],
}


def test_parse_archive_index_enforces_provider_and_max_season():
    entries = fxg.parse_archive_index(SAMPLE_INDEX)
    assert len(entries) == 1
    assert entries[0].league == "epl"
    assert entries[0].season == 2025
    assert entries[0].csv_url("standings") == "https://www.xgtables.io/history/epl/2025/standings.csv"


def test_parse_archive_index_rejects_non_understat_provider():
    bad = dict(SAMPLE_INDEX, provider="Sportmonks")
    with pytest.raises(ValueError, match="Refusing non-Understat"):
        fxg.parse_archive_index(bad)


def test_validate_requested_seasons_rejects_2026_sportmonks():
    assert fxg.validate_requested_seasons([2017, 2025]) == [2017, 2025]
    with pytest.raises(ValueError, match="MAX_ALLOWED_ARCHIVE_SEASON"):
        fxg.validate_requested_seasons([2026])


def test_resolve_tables_handles_all_and_invalid():
    assert fxg.resolve_tables(["all"]) == list(fxg.VALID_TABLES)
    assert fxg.resolve_tables(["standings.csv", "fixtures"]) == ["standings", "fixtures"]
    with pytest.raises(ValueError, match="Unknown table"):
        fxg.resolve_tables(["details"])


def test_download_tables_writes_and_caches_csv(tmp_path: Path):
    entries = fxg.parse_archive_index(SAMPLE_INDEX)
    calls: list[str] = []

    def fake_fetcher(url: str, timeout: int = 60) -> bytes:
        calls.append(url)
        return b"team,mp,xG,xGA\nArsenal,38,74.2,31.5\nLiverpool,38,81.0,34.1\n"

    first = fxg.download_tables(
        entries,
        ["standings"],
        tmp_path,
        leagues=["epl"],
        seasons=[2025],
        fetcher=fake_fetcher,
    )
    assert len(first) == 1
    assert first[0]["status"] == "downloaded"
    assert first[0]["rows"] == 2
    assert first[0]["cols"] == 4
    assert len(calls) == 1

    # Second call without overwrite should use cached file without fetching
    second = fxg.download_tables(
        entries,
        ["standings"],
        tmp_path,
        leagues=["epl"],
        seasons=[2025],
        fetcher=fake_fetcher,
    )
    assert second[0]["status"] == "cached"
    assert len(calls) == 1
