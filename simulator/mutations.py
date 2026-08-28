"""Plausible day-to-day mutations of FactPages tables.

Why this exists: Type 2 history and restatements can only be observed by
comparing retrievals, so on day one there is exactly one state per table and
nothing to build Stages 4-6 against. This generates the future.

Every mutation is modelled on something verified in the real data on 2026-08-28,
not invented:

  * `datesyncNPD` holds the current date on every row of 5 of 6 tables
  * production is published ~2 months in arrears (last month present: 2026-06)
  * 70 rows carry NEGATIVE volumes - retroactive reallocations between fields
  * wellbore status is a live enum: PRODUCING / CLOSED / INJECTING / P&A / PLUGGED
  * `field_operator_hst` carries fldOperatorFrom / fldOperatorTo, and ALBUSKJELL
    changed operator four times

Determinism is a requirement, not a nicety: surrogate keys churn if versioning is
non-deterministic, so a given (seed, day) must always produce the same bytes.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from datetime import date, timedelta

# Realistic transitions. A plugged well never reopens; producers get shut in and
# sometimes restart; injectors are converted producers.
STATUS_TRANSITIONS: dict[str, tuple[str, ...]] = {
    "PRODUCING": ("CLOSED", "INJECTING"),
    "INJECTING": ("CLOSED", "PRODUCING"),
    "CLOSED": ("PRODUCING", "P&A"),
    "P&A": ("PLUGGED",),
    "PLUGGED": (),
    "ONLINE/OPERATIONAL": ("CLOSED",),
}

VOLATILE = "datesyncnpd"


@dataclass
class Table:
    name: str
    header: list[str]
    rows: list[list[str]]
    crlf: bool = False
    bom: bool = True
    _idx: dict[str, int] = field(default_factory=dict, repr=False)

    def __post_init__(self) -> None:
        self._idx = {c.strip().lower(): i for i, c in enumerate(self.header)}

    def col(self, name: str) -> int | None:
        return self._idx.get(name.lower())


def _nok(d: date) -> str:
    return d.strftime("%d.%m.%Y")


def stamp_datesync(t: Table, today: date) -> int:
    """Every table with the column gets today's date on every row. This alone
    changes the byte hash daily while changing no data - the exact thing the
    semantic hash exists to see through."""
    i = t.col(VOLATILE)
    if i is None:
        return 0
    for r in t.rows:
        if i < len(r):
            r[i] = _nok(today)
    return len(t.rows)


def _bump(value: str, pct: float) -> str:
    try:
        v = float(value)
    except ValueError:
        return value
    return f"{v * (1 + pct):.5f}"


def mutate_production(t: Table, today: date, rng: random.Random) -> list[str]:
    """Append the monthly publish; restate prior months; occasionally reallocate."""
    notes: list[str] = []
    c_year, c_month = t.col("prfYear"), t.col("prfMonth")
    c_id, c_name = t.col("prfNpdidInformationCarrier"), t.col("prfInformationCarrier")
    measures = [t.col(c) for c in (
        "prfPrdOilNetMillSm3", "prfPrdGasNetBillSm3", "prfPrdNGLNetMillSm3",
        "prfPrdCondensateNetMillSm3", "prfPrdOeNetMillSm3",
        "prfPrdProducedWaterInFieldMillSm3")]
    if None in (c_year, c_month, c_id) or any(m is None for m in measures):
        return notes

    # --- the monthly publish, on the 20th, ~2 months in arrears ---
    if today.day == 20:
        latest = max((int(r[c_year]), int(r[c_month])) for r in t.rows)
        ny, nm = (latest[0] + 1, 1) if latest[1] == 12 else (latest[0], latest[1] + 1)
        recent = {}
        for r in t.rows:
            if (int(r[c_year]), int(r[c_month])) == latest:
                recent[r[c_id]] = r
        new_rows = []
        for r in recent.values():
            nr = list(r)
            nr[c_year], nr[c_month] = str(ny), str(nm)
            for m in measures:
                nr[m] = _bump(nr[m], rng.uniform(-0.06, 0.04))   # gentle decline
            new_rows.append(nr)
        t.rows.extend(new_rows)
        notes.append(f"published {ny}-{nm:02d}: {len(new_rows)} field-months appended")

    # --- restatements: a prior month's figure is revised ---
    if rng.random() < 0.25 and len(t.rows) > 50:
        n = rng.randint(1, 4)
        for r in rng.sample(t.rows[-1500:], k=min(n, 1500)):
            pct = rng.uniform(-0.03, 0.03)
            for m in measures[:5]:
                r[m] = _bump(r[m], pct)
        notes.append(f"restated {n} prior field-months by up to 3%")

    # --- reallocation: a negative correction row, as seen 70 times in real data ---
    if rng.random() < 0.05:
        donor = rng.choice(t.rows)
        nr = list(donor)
        for m in measures[:5]:
            nr[m] = _bump(nr[m], -1.98)         # flips sign, ~-98% magnitude
        t.rows.append(nr)
        notes.append(f"negative reallocation for {donor[c_name] if c_name is not None else '?'}")
    return notes


def mutate_wellbore_status(t: Table, today: date, rng: random.Random) -> list[str]:
    notes: list[str] = []
    c_status, c_name = t.col("wlbStatus"), t.col("wlbWellboreName")
    c_plug = t.col("wlbPluggedDate")
    if c_status is None:
        return notes
    movable = [r for r in t.rows if c_status < len(r) and STATUS_TRANSITIONS.get(r[c_status])]
    if not movable:
        return notes
    for r in rng.sample(movable, k=min(rng.randint(1, 3), len(movable))):
        old = r[c_status]
        new = rng.choice(STATUS_TRANSITIONS[old])
        r[c_status] = new
        if new == "PLUGGED" and c_plug is not None and c_plug < len(r) and not r[c_plug]:
            r[c_plug] = _nok(today)
        notes.append(f"{r[c_name] if c_name is not None else '?'}: {old} -> {new}")
    return notes


def mutate_operator(t: Table, today: date, rng: random.Random) -> list[str]:
    """Close an open operatorship and open its successor - the source's own
    valid-time history, which our Type 2 build gets reconciled against."""
    notes: list[str] = []
    c_to, c_from = t.col("fldOperatorTo"), t.col("fldOperatorFrom")
    c_cmp, c_fld = t.col("cmpLongName"), t.col("fldName")
    if None in (c_to, c_from, c_cmp):
        return notes
    if rng.random() >= 0.08:
        return notes
    open_rows = [r for r in t.rows if c_to < len(r) and not r[c_to].strip()]
    if not open_rows:
        return notes
    r = rng.choice(open_rows)
    successor = rng.choice(["Equinor Energy AS", "Aker BP ASA", "Vår Energi ASA",
                            "TotalEnergies EP Norge AS", "ConocoPhillips Skandinavia AS"])
    if successor == r[c_cmp]:
        return notes
    r[c_to] = _nok(today - timedelta(days=1))
    nr = list(r)
    nr[c_from], nr[c_to], nr[c_cmp] = _nok(today), "", successor
    t.rows.append(nr)
    notes.append(f"{r[c_fld] if c_fld is not None else '?'}: operator {r[c_cmp]} -> {successor}")
    return notes


MUTATORS = {
    "field_production_monthly": mutate_production,
    "wellbore_development_all": mutate_wellbore_status,
    "field_operator_hst": mutate_operator,
}


def advance(tables: dict[str, Table], today: date, seed: int, day_index: int) -> dict[str, list[str]]:
    """Apply one virtual day. Seeded per day so (seed, day) reproduces exactly."""
    log: dict[str, list[str]] = {}
    for name, t in tables.items():
        rng = random.Random(f"{seed}:{day_index}:{name}")
        notes = MUTATORS[name](t, today, rng) if name in MUTATORS else []
        stamp_datesync(t, today)
        if notes:
            log[name] = notes
    return log
