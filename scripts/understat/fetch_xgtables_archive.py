#!/usr/bin/env python3
"""
Download historical Understat CSV archives (2017/18 through 2025/26) from
xGtables.io's published archive index (`https://www.xgtables.io/history/index.json`).

Terms & Scope Guardrail (per https://www.xgtables.io/data/):
- Seasons 2017..2025 (2017/18 through 2025/26) are explicitly offered by
  xGtables.io as downloadable Understat CSV archives (`fixtures.csv`,
  `shots.csv`, `appearances.csv`, `standings.csv`, `players.csv`).
- The 2026/27 season onwards is provided by Sportmonks and is NOT downloadable
  and may not be copied or collected by automated means.
- This script strictly enforces `season <= MAX_ALLOWED_ARCHIVE_SEASON` (2025)
  and `provider == "Understat"` and never touches live/Sportmonks pages.

Usage examples:
  python fetch_xgtables_archive.py --list
  python fetch_xgtables_archive.py --league epl --season 2025 --tables standings fixtures --out ./out
  python fetch_xgtables_archive.py --league epl la-liga --season 2024 2025 --tables all --out ./out
"""

from __future__ import annotations

import argparse
import csv
import io
import json
import sys
import urllib.parse
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Sequence

BASE_HISTORY_URL = "https://www.xgtables.io/history/"
INDEX_URL = f"{BASE_HISTORY_URL}index.json"
MAX_ALLOWED_ARCHIVE_SEASON = 2025
ALLOWED_PROVIDER = "Understat"
VALID_TABLES = ("fixtures", "shots", "appearances", "standings", "players")
DEFAULT_USER_AGENT = "pannadata-xgtables-archive-fetcher/1.0 (+https://github.com/peteowen1/pannadata)"


@dataclass(frozen=True)
class SeasonEntry:
    league: str
    season: int
    downloads: dict[str, str]
    expected_fixtures: int | None = None
    expected_shots: int | None = None
    expected_players: int | None = None

    def csv_url(self, table: str) -> str:
        key = f"{table}.csv"
        if key not in self.downloads:
            raise KeyError(f"Table '{table}' ({key}) not available for {self.league} {self.season}")
        return urllib.parse.urljoin(BASE_HISTORY_URL, self.downloads[key])


def _http_get_bytes(url: str, timeout: int = 30) -> bytes:
    req = urllib.request.Request(url, headers={"User-Agent": DEFAULT_USER_AGENT})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        status = getattr(resp, "status", 200)
        if status != 200:
            raise RuntimeError(f"Unexpected HTTP {status} for {url}")
        return resp.read()


def parse_archive_index(payload: dict) -> list[SeasonEntry]:
    """Parse and validate xGtables.io `/history/index.json` payload."""
    provider = payload.get("provider")
    if provider != ALLOWED_PROVIDER:
        raise ValueError(
            f"Refusing non-Understat archive provider {provider!r}; "
            f"only {ALLOWED_PROVIDER!r} downloadable archives are permitted."
        )

    entries: list[SeasonEntry] = []
    for raw in payload.get("seasons", []):
        season = int(raw["season"])
        if season > MAX_ALLOWED_ARCHIVE_SEASON:
            # Hard guardrail: skip any post-2025/26 season automatically
            continue
        league = str(raw["league"]).strip().lower()
        downloads = {str(k): str(v) for k, v in (raw.get("downloads") or {}).items()}
        entries.append(
            SeasonEntry(
                league=league,
                season=season,
                downloads=downloads,
                expected_fixtures=raw.get("fixtures"),
                expected_shots=raw.get("shots"),
                expected_players=raw.get("players"),
            )
        )
    return entries


def fetch_archive_index(index_url: str = INDEX_URL, timeout: int = 30) -> list[SeasonEntry]:
    raw = _http_get_bytes(index_url, timeout=timeout)
    payload = json.loads(raw.decode("utf-8"))
    return parse_archive_index(payload)


def validate_requested_seasons(seasons: Iterable[int]) -> list[int]:
    validated: list[int] = []
    for s in seasons:
        si = int(s)
        if si > MAX_ALLOWED_ARCHIVE_SEASON:
            raise ValueError(
                f"Season {si} exceeds MAX_ALLOWED_ARCHIVE_SEASON ({MAX_ALLOWED_ARCHIVE_SEASON}). "
                "2026/27+ data on xGtables.io is Sportmonks-sourced and must not be scraped."
            )
        if si < 2014:
            raise ValueError(f"Season {si} is out of expected Understat range.")
        validated.append(si)
    return validated


def resolve_tables(tables: Sequence[str]) -> list[str]:
    if not tables or "all" in tables:
        return list(VALID_TABLES)
    resolved: list[str] = []
    for t in tables:
        norm = t.strip().lower().removesuffix(".csv")
        if norm not in VALID_TABLES:
            raise ValueError(f"Unknown table {t!r}; valid choices: {', '.join(VALID_TABLES)} or 'all'")
        if norm not in resolved:
            resolved.append(norm)
    return resolved


def validate_csv_bytes(data: bytes, table: str) -> tuple[list[str], int]:
    """Verify downloaded CSV has a non-empty header and >=1 data row."""
    text = data.decode("utf-8-sig")
    reader = csv.reader(io.StringIO(text))
    header = next(reader, None)
    if not header or not any(col.strip() for col in header):
        raise ValueError(f"Downloaded {table}.csv has empty header")
    row_count = sum(1 for row in reader if any(cell.strip() for cell in row))
    if row_count == 0:
        raise ValueError(f"Downloaded {table}.csv has 0 data rows")
    return header, row_count


def download_tables(
    entries: Sequence[SeasonEntry],
    tables: Sequence[str],
    out_dir: Path,
    *,
    leagues: Sequence[str] | None = None,
    seasons: Sequence[int] | None = None,
    overwrite: bool = False,
    timeout: int = 60,
    fetcher=_http_get_bytes,
) -> list[dict]:
    """Download selected Understat archive CSVs to `<out_dir>/<league>/<season>/<table>.csv`."""
    wanted_leagues = {lg.strip().lower() for lg in leagues} if leagues else None
    wanted_seasons = set(validate_requested_seasons(seasons)) if seasons else None
    wanted_tables = resolve_tables(tables)

    matched = [
        e
        for e in entries
        if (wanted_leagues is None or e.league in wanted_leagues)
        and (wanted_seasons is None or e.season in wanted_seasons)
    ]
    if not matched:
        raise ValueError(
            f"No archive entries matched leagues={sorted(wanted_leagues) if wanted_leagues else 'ALL'} "
            f"seasons={sorted(wanted_seasons) if wanted_seasons else 'ALL'}"
        )

    results: list[dict] = []
    for entry in matched:
        if entry.season > MAX_ALLOWED_ARCHIVE_SEASON:
            raise ValueError(f"Refusing season {entry.season} > {MAX_ALLOWED_ARCHIVE_SEASON}")
        dest_folder = out_dir / entry.league / str(entry.season)
        dest_folder.mkdir(parents=True, exist_ok=True)
        for table in wanted_tables:
            dest_file = dest_folder / f"{table}.csv"
            url = entry.csv_url(table)
            if dest_file.exists() and not overwrite:
                raw = dest_file.read_bytes()
                header, rows = validate_csv_bytes(raw, table)
                results.append(
                    {
                        "league": entry.league,
                        "season": entry.season,
                        "table": table,
                        "path": str(dest_file),
                        "rows": rows,
                        "cols": len(header),
                        "status": "cached",
                    }
                )
                continue

            raw = fetcher(url, timeout=timeout)
            header, rows = validate_csv_bytes(raw, table)
            dest_file.write_bytes(raw)
            results.append(
                {
                    "league": entry.league,
                    "season": entry.season,
                    "table": table,
                    "path": str(dest_file),
                    "rows": rows,
                    "cols": len(header),
                    "status": "downloaded",
                }
            )
    return results


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Fetch downloadable Understat 2017/18-2025/26 CSV archives from xGtables.io"
    )
    p.add_argument("--list", action="store_true", help="List available leagues and seasons and exit")
    p.add_argument("--league", nargs="+", help="League slug(s): epl, la-liga, bundesliga, serie-a, ligue-1")
    p.add_argument("--season", nargs="+", type=int, help="Season start year(s), e.g. 2024 2025 (max 2025)")
    p.add_argument(
        "--tables",
        nargs="+",
        default=["standings", "fixtures"],
        help=f"Tables to download ({', '.join(VALID_TABLES)}, or 'all')",
    )
    p.add_argument(
        "--out",
        type=Path,
        default=Path("data/understat_xgtables"),
        help="Output directory for downloaded CSVs",
    )
    p.add_argument("--overwrite", action="store_true", help="Overwrite existing local CSV files")
    p.add_argument("--timeout", type=int, default=60, help="HTTP timeout in seconds")
    return p


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.season:
        validate_requested_seasons(args.season)

    entries = fetch_archive_index(timeout=args.timeout)
    if args.list:
        by_league: dict[str, list[int]] = {}
        for e in entries:
            by_league.setdefault(e.league, []).append(e.season)
        print(f"xGtables.io Understat archive ({len(entries)} league-seasons, max season {MAX_ALLOWED_ARCHIVE_SEASON}):")
        for lg in sorted(by_league):
            yrs = sorted(by_league[lg])
            print(f"  {lg:12s}: {yrs[0]}..{yrs[-1]} ({len(yrs)} seasons)")
        return 0

    results = download_tables(
        entries,
        args.tables,
        args.out,
        leagues=args.league,
        seasons=args.season,
        overwrite=args.overwrite,
        timeout=args.timeout,
    )
    for r in results:
        print(
            f"[{r['status']:10s}] {r['league']} {r['season']} {r['table']:11s} -> "
            f"{r['rows']:5d} rows x {r['cols']:2d} cols ({r['path']})"
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
