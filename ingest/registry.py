"""Load and validate the fetch registry (data/sources.yml).

Knows nothing about HTTP, Postgres or Dagster on purpose: it turns YAML into
frozen dataclasses and raises on anything malformed.

Why validate here rather than lazily in the fetcher: the registry is read at
module import time so that Dagster can build one asset per table *at definition
time*. A typo must therefore fail at import, not surface as a KeyError inside a
scheduled run three hours later. (Dagster trap: a bad run_config only fails when
the schedule fires. Closing over a validated spec removes run_config entirely.)
"""

from __future__ import annotations

import logging
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any
from urllib.parse import urlencode

import yaml

log = logging.getLogger(__name__)

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SOURCES_PATH = REPO_ROOT / "data" / "sources.yml"

_REQUIRED_DEFAULTS = {
    "url_template", "params", "cadence", "timeout_s", "connect_timeout_s",
    "max_retries", "backoff_base_s", "min_interval_s", "user_agent",
    "volatile_columns",
}


class RegistryError(ValueError):
    """Raised for any malformed registry. Deliberately fatal."""


@dataclass(frozen=True)
class FetchDefaults:
    cadence: str
    timeout_s: int
    connect_timeout_s: int
    max_retries: int
    backoff_base_s: float
    min_interval_s: float
    user_agent: str
    # Columns whose value changes on every retrieval and therefore must not
    # count as a data change. Matched case-insensitively.
    volatile_columns: tuple[str, ...]


@dataclass(frozen=True)
class TableSpec:
    name: str
    url: str
    cadence: str
    # None means "not pinned": drift is still detected against this table's own
    # previous fetch, but a change does not require a human to edit git.
    expected_columns: tuple[str, ...] | None


def _require(cond: bool, msg: str) -> None:
    if not cond:
        raise RegistryError(msg)


def _build_url(url_template: str, params: dict[str, Any], table: str) -> str:
    # The endpoint is an SSRS report export, not a REST API. The report path is
    # the FIRST query component and is a bare path, not a key=value pair, so it
    # cannot come out of urlencode(). Params are appended after it with '&'.
    # Verified 2026-08-28: percent-encoded colons (rs%3ACommand) are accepted and
    # return byte-identical output, so urlencode() over params is safe here.
    return url_template.format(table=table) + "&" + urlencode(params)


def load_registry(path: Path | str | None = None) -> tuple[FetchDefaults, list[TableSpec]]:
    if path is None:
        path = os.environ.get("SODIR_SOURCES_YML") or DEFAULT_SOURCES_PATH
    path = Path(path)
    _require(path.is_file(), f"registry not found: {path}")

    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    _require(isinstance(raw, dict), f"{path}: top level must be a mapping")
    _require(
        set(raw) == {"defaults", "tables"},
        f"{path}: top level must be exactly {{defaults, tables}}, got {sorted(raw)}",
    )

    d = raw["defaults"]
    _require(isinstance(d, dict), f"{path}: 'defaults' must be a mapping")
    missing = _REQUIRED_DEFAULTS - set(d)
    _require(not missing, f"{path}: defaults missing {sorted(missing)}")
    unknown = set(d) - _REQUIRED_DEFAULTS
    _require(not unknown, f"{path}: defaults has unknown keys {sorted(unknown)}")

    _require(
        "{table}" in d["url_template"],
        f"{path}: url_template must contain the '{{table}}' placeholder",
    )
    _require(isinstance(d["params"], dict) and d["params"], f"{path}: params must be a non-empty mapping")
    # Verified 2026-08-28 against the live endpoint: omitting Top100=false returns
    # 301 rows (23,050 bytes) instead of 28,349 (2,017,967). It is load-bearing.
    _require(
        str(d["params"].get("Top100", "")).lower() == "false",
        f"{path}: params.Top100 must be 'false' or the endpoint caps output at 300 rows",
    )

    defaults = FetchDefaults(
        cadence=str(d["cadence"]),
        timeout_s=int(d["timeout_s"]),
        connect_timeout_s=int(d["connect_timeout_s"]),
        max_retries=int(d["max_retries"]),
        backoff_base_s=float(d["backoff_base_s"]),
        min_interval_s=float(d["min_interval_s"]),
        user_agent=str(d["user_agent"]),
        volatile_columns=tuple(d["volatile_columns"] or ()),
    )
    _require(defaults.max_retries >= 1, "max_retries must be >= 1")
    _require(defaults.min_interval_s >= 0, "min_interval_s must be >= 0")
    if "example.com" in defaults.user_agent:
        log.warning(
            "user_agent still contains a placeholder contact (%s). Set a real one "
            "before running on a schedule - this is a public regulator's server.",
            defaults.user_agent,
        )

    tbl = raw["tables"]
    _require(isinstance(tbl, list) and tbl, f"{path}: 'tables' must be a non-empty list")

    specs: list[TableSpec] = []
    seen: set[str] = set()
    for i, entry in enumerate(tbl):
        where = f"{path}: tables[{i}]"
        _require(isinstance(entry, dict), f"{where} must be a mapping")
        unknown = set(entry) - {"name", "expected_columns", "cadence"}
        _require(not unknown, f"{where} has unknown keys {sorted(unknown)}")

        name = entry.get("name")
        _require(isinstance(name, str) and name, f"{where} missing 'name'")
        _require(
            all(c.islower() or c.isdigit() or c == "_" for c in name),
            f"{where}: name {name!r} must be lowercase/digits/underscore",
        )
        _require(name not in seen, f"{where}: duplicate table name {name!r}")
        seen.add(name)

        cols = entry.get("expected_columns")
        if cols is not None:
            _require(isinstance(cols, list) and cols, f"{where}: expected_columns must be a non-empty list")
            _require(
                all(isinstance(c, str) and c.strip() for c in cols),
                f"{where}: expected_columns must be non-empty strings",
            )
            # Guards the exact bug this file was born with: `expected_columns: [...]`
            # is valid YAML and parses to the single-element list ['...'].
            _require(
                "..." not in cols,
                f"{where}: expected_columns contains the literal '...' placeholder",
            )
            _require(len(set(cols)) == len(cols), f"{where}: expected_columns has duplicates")
            cols = tuple(cols)

        specs.append(
            TableSpec(
                name=name,
                url=_build_url(d["url_template"], d["params"], name),
                cadence=str(entry.get("cadence", defaults.cadence)),
                expected_columns=cols,
            )
        )

    return defaults, specs
