"""The instruments, each declared once. Stdlib only.

An instrument is one way to Measure and Score. Its Score module
(`boxes/score_<name>.py`) declares it as `SPEC`, an `Instrument`, and
`get(name)` reads it from there. `box.py`, the store, Compare and Decide look
an instrument up here and branch on nothing else: what differs between
instruments is a field of its `Instrument`.

A field that runs a box takes the same few things for every instrument:

  measure(a, w, s)            the command's arguments, the Workload and the
                              Subject: a Measurement. None: the instrument
                              has no Measure of its own (the simulation).
  workload_now(a, st, w)      the Workload to score with, checked against
                              the set or query file as it is now: (workload,
                              a note to print or ""). Refuses an item change.
  scorer(a, st, m, w)         the Scorer the command's arguments ask for.
  context(a)                  what Score needs beyond the Measurement and
                              the Workload (the set, a base replay, a
                              Candidate), from the command's arguments.
  context_of(sc, w)           the same, read back from a stored Scorecard,
                              so a Scorecard can be made again (box.py redo).
  score(st, m, w, by, ctx)    the Scorecard.
  keep_rule(a)                the keep rule, with the command's settings.
  redo_refusal(old, new)      why a Scorecard cannot be made again under a
                              new Scorer for free, or None.
  decision_columns(d, c, keep) what a Decision stores beside itself (the
                              answer run: its score and each question's
                              role). The store's one decision writer asks.
"""
from __future__ import annotations

import dataclasses
import importlib
from typing import Any, Callable

from boxes import values

NAMES = ("search", "answer", "replay", "simulation")


def no_extra_rows(sc: values.Scorecard) -> dict[str, list[dict[str, Any]]]:
    return {}


def detail_out(v: dict[str, Any]) -> dict[str, Any]:
    """A verdict's detail as stored: the verdict whole (the store keeps its own columns apart)."""
    return v


def detail_in(d: dict[str, Any]) -> dict[str, Any]:
    """A verdict's detail as read back: as it was stored."""
    return d


@dataclasses.dataclass(frozen=True)
class Instrument:
    name: str
    # Which loop it measures: its Measurement is a `quality` or a `latency` measurement row.
    loop: str
    # Its statuses, best first; an item outside them is undecided.
    statuses: tuple[str, ...]
    measure: Callable[..., values.Measurement] | None
    # Whether Measure asks the server: then the server must still serve the Subject before and after.
    live: bool
    workload_now: Callable[..., tuple[values.Workload, str]]
    scorer: Callable[..., values.Scorer]
    context: Callable[[Any], dict[str, Any]]
    context_of: Callable[[values.Scorecard, values.Workload], dict[str, Any]]
    score: Callable[..., values.Scorecard]
    # What `box.py score` prints.
    line: Callable[[values.Scorecard], str]
    # The total `box.py compare` prints: (words, totals key).
    headline: tuple[str, str]
    keep_rule: Callable[[Any], dict[str, Any]]
    # Several scorecards a side (compare.pool), or one.
    pooled: bool = False
    # The statuses on which an item got what it needed. Two different statuses outside them are not ranked
    # against each other by Compare (compare.score_move): the item is the same. Empty: every status ranks.
    found: tuple[str, ...] = ()
    # A side's totals over some of its verdicts: (verdicts, the scorecard's totals) -> totals. None when its
    # totals cannot be made from verdicts alone.
    rest_totals: Callable[[list[dict[str, Any]], dict[str, Any]], dict[str, Any]] | None = None
    # Rows of other tables the store writes beside the Scorecard (the search check's needs).
    extra_rows: Callable[[values.Scorecard], dict[str, list[dict[str, Any]]]] = no_extra_rows
    # What a verdict stores as columns of its own beside detail_json, for the history to read.
    columns: Callable[[dict[str, Any]], dict[str, Any]] = lambda v: {}
    # How a verdict's detail is written to `verdict.detail_json` and read back.
    detail_out: Callable[[dict[str, Any]], dict[str, Any]] = detail_out
    detail_in: Callable[[dict[str, Any]], dict[str, Any]] = detail_in
    # How a verdict reads as `pass`, `fail` or `undecided`, by name; the first
    # is the default (boxes/agree.py).
    readings: dict[str, Callable[[dict[str, Any]], str]] = dataclasses.field(default_factory=dict)
    # Why a Scorecard made by `old` cannot be made again by `new` from the
    # stored Measurement without a paid call, or None when it can (box.py redo).
    redo_refusal: Callable[[values.Scorer, values.Scorer], str | None] = lambda old, new: None
    # Diagnose, when it has one: the name of a module with `diagnose` and `lines`.
    diagnose: str | None = None
    # What each item moved with nothing changed, attached to a Comparison before it is decided: (the
    # comparison, the base Scorecard, the other Scorecards of the base's unchanged model, the candidate's)
    # -> the Comparison with its noise. None: the instrument measures no noise (a replay does: a time moves
    # from call to call and from replay to replay, and the keep rule holds a move to it).
    noise: Callable[..., values.Comparison] | None = None
    # What a Decision of this instrument stores beside itself, for the history to read: (decision,
    # comparison, the keep rule's reading when the caller holds it) -> columns of its row, with `questions`
    # for the rows of its decision_item table. None: the store's own counts (items gained, items lost).
    decision_columns: Callable[..., dict[str, Any]] | None = None


def get(name: str) -> Instrument:
    if name not in NAMES:
        raise SystemExit(f"Refused: no instrument {name!r}. Fix: one of {', '.join(NAMES)}.")
    return importlib.import_module(f"boxes.score_{name}").SPEC


def measuring() -> list[str]:
    """The instruments with a Measure of their own."""
    return [n for n in NAMES if get(n).measure is not None]


def by_status(passes: tuple[str, ...], fails: tuple[str, ...]) -> Callable[[dict[str, Any]], str]:
    """A reading from statuses: `pass` for one in `passes`, `fail` for one in `fails`, else `undecided`."""
    return lambda v: "pass" if v.get("status") in passes else "fail" if v.get("status") in fails else "undecided"
