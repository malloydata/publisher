"""The values the boxes pass to each other. The one definition of each.

Every value is a plain frozen dataclass of JSON values. Its id is a hash of
its content and of the ids of the values it came from, so equal content from
equal parents has the same id, and a different parent gives a different id.
A field named in `NOT_CONTENT` (a timestamp, a log line) is kept and stored
but left out of the id.
"""
from __future__ import annotations

import dataclasses
import hashlib
import json
from typing import Any, ClassVar

# The fields of a workload item that a box other than Score may read. Anything
# else on a case (expectedEntities, coverage, a golden) is a golden.
# `searchesFrom` is not on a case: the search check sets it to where an item's
# searches came from ("run": an answerer sent them; "set": the set's own).
# `tries` is not on a case either: the search check's items carry, per stored
# try, the get_context calls its answerer made, each as it was sent
# ({"run", "calls": [{"search_targets", "scopes"}]}, chain.searched_workload).
ITEM_FIELDS = ("qid", "question", "split", "tags", "scope", "scopes", "givens", "filter_params", "context",
               "searchesFrom", "tries")
TARGET_FIELDS = ("target_type", "search_text", "example_values", "tags")
# The part of an item's `context` Measure may see: the earlier questions a
# follow-up depends on, which the answer run puts to the answerer first
# (measure_answer.replay_prior). Its other goldens (`nextMessage`, the judge's
# evidence; `earlierMessages`, a judging set's answers) are not workload.
CONTEXT_FIELDS = ("priorQuestions",)


def make_id(prefix: str, content: dict[str, Any], parents: list[str]) -> str:
    """`<prefix>-<16 hex>`: sha256 over the content and the parent ids, in order."""
    blob = json.dumps({"content": content, "parents": list(parents)}, sort_keys=True,
                      separators=(",", ":"), ensure_ascii=False, default=str)
    return f"{prefix}-{hashlib.sha256(blob.encode()).hexdigest()[:16]}"


def by_qid(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(rows, key=lambda x: str(x.get("qid")))


class Value:
    PREFIX: ClassVar[str] = ""
    NOT_CONTENT: ClassVar[tuple[str, ...]] = ()
    # Fields added after values were stored: left out of the id while empty,
    # so a value stored before the field existed keeps its id.
    LATER: ClassVar[tuple[str, ...]] = ()
    # Lists of questions: their order is not content. A pulled set is written in
    # qid order, whatever order the set had where the run began.
    ANY_ORDER: ClassVar[tuple[str, ...]] = ()

    def parents(self) -> list[str]:
        return []

    def content(self) -> dict[str, Any]:
        c = {f.name: getattr(self, f.name) for f in dataclasses.fields(self)  # type: ignore[arg-type]
             if f.name not in self.NOT_CONTENT and not (f.name in self.LATER and not getattr(self, f.name))}
        return {**c, **{k: by_qid(c[k]) for k in self.ANY_ORDER if k in c}}

    @property
    def id(self) -> str:
        return self.__dict__.get("_read_as") or make_id(self.PREFIX, self.content(), self.parents())


def read_as(value: "Value", vid: str) -> "Value":
    """`value`, read from the record under the id `vid`: it keeps that id. The
    fields read back are not always the ones the id was made from: a workflow
    stores a value's row with its own columns beside the value's (R writes a
    run's status and end time over a Measurement's), and the converter
    rewrites an old record's fields to today's and keeps each id. What was
    read by an id is that value: every row that names it names this id, and
    the lineage joins up. Every reader of the Store that reads one value by
    its id returns it through here. A changed copy (dataclasses.replace) is a
    new value with its own id."""
    if vid:
        object.__setattr__(value, "_read_as", vid)
    return value


@dataclasses.dataclass(frozen=True)
class Workload(Value):
    """What is measured: the set's items with no golden in them, and their versions.

    `items` hold only ITEM_FIELDS, and each search target only TARGET_FIELDS.
    `shas` gives each item two hashes: `item_sha`, over what Measure reads
    (the item as it is in `items`), and `golden_sha`, over everything else on
    the case, which only Score reads. `items_version` is a hash of every
    item_sha and `goldens_version` of every golden_sha (`versions`). `version` is
    the set's content hash (ledger.dataset_sha), goldens included.

    The id is made from the items alone: a golden repair keeps the Workload, and
    so every Measurement of it, and changes only `goldens_version`."""
    PREFIX: ClassVar[str] = "wl"
    NOT_CONTENT: ClassVar[tuple[str, ...]] = ("set_dir", "version", "goldens_version", "shas")
    LATER: ClassVar[tuple[str, ...]] = ("items_version",)
    ANY_ORDER: ClassVar[tuple[str, ...]] = ("items",)
    set_name: str
    version: str
    items: list[dict[str, Any]]
    set_dir: str = ""
    items_version: str = ""
    goldens_version: str = ""
    shas: list[dict[str, Any]] = dataclasses.field(default_factory=list)


def sha(x: Any) -> str:
    """A short hash of a JSON value, keys sorted: 16 hex."""
    blob = json.dumps(x, sort_keys=True, separators=(",", ":"), ensure_ascii=False, default=str)
    return hashlib.sha256(blob.encode()).hexdigest()[:16]


def versions(shas: list[dict[str, Any]]) -> tuple[str, str]:
    """(items_version, goldens_version) of a workload's per-item hashes, whatever order the questions are in."""
    shas = by_qid(shas)
    return (sha([[x["qid"], x["item_sha"]] for x in shas]), sha([[x["qid"], x["golden_sha"]] for x in shas]))


def stamp(verdicts: list[dict[str, Any]], w: "Workload") -> list[dict[str, Any]]:
    """Each verdict with its item's `item_sha` and `golden_sha`, so Compare can
    set aside an item whose question or key changed between two Scorecards.
    Unchanged when the workload has no hashes (pinned before they existed)."""
    by = {x["qid"]: x for x in w.shas}
    if not by:
        return verdicts
    return [{**v, **({"item_sha": by[v["qid"]]["item_sha"], "golden_sha": by[v["qid"]]["golden_sha"]}
                     if v.get("qid") in by else {})} for v in verdicts]


@dataclasses.dataclass(frozen=True)
class Golden(Value):
    """The golden for a workload's items. Read only by Score. Per item:
    `qid`, the case's `expectedEntities` and `coverage`, and one
    `expectedEntities` per search target, in the item's order."""
    PREFIX: ClassVar[str] = "ky"
    ANY_ORDER: ClassVar[tuple[str, ...]] = ("items",)
    workload_id: str
    items: list[dict[str, Any]]

    def parents(self) -> list[str]:
        return [self.workload_id]


@dataclasses.dataclass(frozen=True)
class Routes(Value):
    """The routes and needs of a workload's questions on one model version
    (Golden; golden_routes.py, golden_rules "Routes"). Per item: `qid`,
    `golden_sha` (the fixed part the routes were checked against), `routes`
    (each its `query`, `reading`, `source`, `view`, `joins`, `fields`, `needs`,
    `state` and `copies`: the published sources built on its source, with
    what its query gives there), `missing` (the definitions the model lacks, so search has
    nothing to find for them) and `state` (the best route's, or
    `nothing_to_find`, or `none`).

    Its parents are the Workload, whose `shas` hold each item's golden_sha,
    and the Subject, whose content hash is the model version. Not the Golden
    value: that holds the needs the search check reads today
    (`expectedEntities`), which these routes are to replace, and a value
    cannot be a parent of its own source. Pin builds it from the set's
    routes files for the content hash it pins (pin.routes)."""
    PREFIX: ClassVar[str] = "rt"
    workload_id: str
    subject_id: str
    content_hash: str
    items: list[dict[str, Any]]

    def parents(self) -> list[str]:
        return [self.workload_id, self.subject_id]


@dataclasses.dataclass(frozen=True)
class Subject(Value):
    """What it is measured on: the served model's content hash, the server,
    and how that server searches (`semantic` or `lexical`).

    Pin also records what it takes to serve that model again: the model
    repository (`model_repo`), its commit (`model_commit`), and when the tree
    was dirty the uncommitted change (`model_diff`, with `model_diff_sha`) and
    any file git does not track (`model_untracked`, named, not kept).
    `pin.rebuild_steps` turns them into steps. None of them is part of the id:
    the content hash names the model."""
    PREFIX: ClassVar[str] = "sb"
    NOT_CONTENT: ClassVar[tuple[str, ...]] = ("gate", "version_id", "model_repo", "model_commit", "model_diff",
                                              "model_diff_sha", "model_untracked")
    content_hash: str
    environment: str
    package: str
    model_path: str
    mcp_url: str
    publisher: str
    search_mode: str
    gate: str = ""
    version_id: str | None = None
    model_repo: str = ""
    model_commit: str = ""
    model_diff: str = ""
    model_diff_sha: str = ""
    model_untracked: list[str] = dataclasses.field(default_factory=list)


@dataclasses.dataclass(frozen=True)
class Measurement(Value):
    """What came back when one instrument ran a workload on a subject. Per
    item: what was sent, what came back, how long it took, any error. No
    verdict and no golden.

    `settings` say how it was run (the search check's timeout and scope; the
    answer run's answerer, turns and effort; the replay's repeats, cold and
    timeout), so two Measurements that differ in how they ran can be told
    apart. Part of the id."""
    PREFIX: ClassVar[str] = "ms"
    LATER: ClassVar[tuple[str, ...]] = ("settings", "finishes")
    instrument: str
    workload_id: str
    subject_id: str
    search_mode: str
    started_at: str
    ended_at: str
    finished: bool
    items: list[dict[str, Any]]
    settings: dict[str, Any] = dataclasses.field(default_factory=dict)
    # The unfinished Measurement this one finishes (boxes/finish.py): its
    # items are reused, and only the ones with no result were measured again.
    finishes: str = ""

    def parents(self) -> list[str]:
        return [self.workload_id, self.subject_id] + ([self.finishes] if self.finishes else [])


@dataclasses.dataclass(frozen=True)
class Scorer(Value):
    """How a Scorecard's verdicts were made: the instrument and its settings
    (the search check's status rule and the delivery routes it credits; the
    answer run's judge, prompt hash, votes and veto; the replay's float
    tolerance; the simulation's method and the constants it ran on). Each
    score module's `scorer()` builds one from where its engine holds them."""
    PREFIX: ClassVar[str] = "sr"
    instrument: str
    settings: dict[str, Any]


@dataclasses.dataclass(frozen=True)
class Scorecard(Value):
    """A verdict per item and the totals. `statuses` lists the instrument's
    statuses best first, which is all Compare needs to rank two of them; an
    item Score cannot judge is `undecided`, outside that order. Each verdict's
    `score` is a number where higher is better, or None.

    `candidate_id` names the Candidate a Scorecard scores when it has no
    Measurement of its own (the simulation forecasts a Candidate's tables
    over the base replay's Measurement); empty otherwise.

    `scorer_id` names the Scorer that made the verdicts. It is a parent, so
    one Measurement scored two ways gives two Scorecards.

    `items_version` and `goldens_version` are the workload's as Score read it,
    and each verdict carries its item's `item_sha` and `golden_sha` (`stamp`).

    `routes_id` names the Routes value Score read the needs and the routes
    from (Golden's, for the Measurement's model version), when it read one."""
    PREFIX: ClassVar[str] = "sc"
    NOT_CONTENT: ClassVar[tuple[str, ...]] = ("at",)
    LATER: ClassVar[tuple[str, ...]] = ("candidate_id", "scorer_id", "items_version", "goldens_version",
                                        "routes_id")
    instrument: str
    measurement_id: str
    golden_id: str
    workload_id: str
    workload_version: str
    subject_id: str
    search_mode: str
    statuses: list[str]
    items: list[dict[str, Any]]
    totals: dict[str, Any]
    at: str = ""
    candidate_id: str = ""
    scorer_id: str = ""
    items_version: str = ""
    goldens_version: str = ""
    routes_id: str = ""

    def parents(self) -> list[str]:
        return ([self.measurement_id, self.golden_id] + ([self.candidate_id] if self.candidate_id else [])
                + ([self.scorer_id] if self.scorer_id else []) + ([self.routes_id] if self.routes_id else []))


@dataclasses.dataclass(frozen=True)
class Finding(Value):
    """Items of one Scorecard that miss or are shaky on one needed field for
    one cause (Diagnose), with eval-diagnose's code and owner for it. `items`
    say, per item, what was searched and what came back instead; `model`
    what the record can tell about the field, and says so where it cannot.

    `failure_group` is the code's failure group (diagnose_rules.group_of, X1
    to X15), or diagnose_rules.NONE_OF_THESE when no group fits. A Finding of
    the model reader (DI2) reads a model version with no scores: its parent
    is the Subject (`subject_id`), and it has no Scorecard or Measurement."""
    PREFIX: ClassVar[str] = "fd"
    NOT_CONTENT: ClassVar[tuple[str, ...]] = ("at",)
    LATER: ClassVar[tuple[str, ...]] = ("failure_group", "subject_id")
    instrument: str
    scorecard_id: str
    measurement_id: str
    need: str
    cause: str
    code: str
    owner: str
    items: list[dict[str, Any]]
    model: dict[str, Any]
    at: str = ""
    failure_group: str = ""
    subject_id: str = ""

    def parents(self) -> list[str]:
        return [x for x in (self.scorecard_id, self.measurement_id, self.subject_id) if x]


@dataclasses.dataclass(frozen=True)
class Candidate(Value):
    """One change to the model: its diff, the items it aims at, and the
    subject it applies to. Applied, it is a new Subject. Stub: this slice
    records one from a diff a person made; Propose is not built.

    `tables` are the stored tables a latency Candidate adds (a simulate
    option's `tables`), which the simulation forecasts; empty for a diff.
    `edit_kind` is the kind of edit a diff states (propose_rules.KINDS_OF_EDIT,
    by name), and `attested_source` who or what says the business means what
    a define edit adds. A define edit with none is flagged
    (propose_rules.unattested), and `unattested_why` is why it went ahead."""
    PREFIX: ClassVar[str] = "cd"
    LATER: ClassVar[tuple[str, ...]] = ("tables", "edit_kind", "attested_source", "unattested_why")
    base_subject_id: str
    diff: str
    aims: list[str]
    title: str = ""
    tables: list[dict[str, Any]] = dataclasses.field(default_factory=list)
    edit_kind: str = ""
    attested_source: str = ""
    unattested_why: str = ""

    def parents(self) -> list[str]:
        return [self.base_subject_id]


@dataclasses.dataclass(frozen=True)
class Comparison(Value):
    """Two scorecards paired item by item. Each item is `gained`, `lost`,
    `same`, or `undecided` (one side could not be judged); the totals sit
    side by side.

    A pooled Comparison (several scorecards a side, the answer run's tries)
    lists every scorecard of a side in `base_scorecard_ids` and
    `candidate_scorecard_ids`, and names the first of each in
    `base_scorecard_id` and `candidate_scorecard_id`. A pair leaves the lists
    empty.

    `candidate_id` names the Candidate this Comparison is of, when something
    says: its candidate Scorecard was scored for one (the simulation), or the
    workflow that compared stored it for one (R's confirm of a latency
    candidate; the Store reads that back). Decide refuses to decide another
    Candidate from it (decide_rules.candidate_refusal). Empty when nothing
    names one."""
    PREFIX: ClassVar[str] = "cp"
    LATER: ClassVar[tuple[str, ...]] = ("base_scorecard_ids", "candidate_scorecard_ids", "candidate_id")
    instrument: str
    workload_version: str
    search_mode: str
    base_scorecard_id: str
    candidate_scorecard_id: str
    base_subject_id: str
    candidate_subject_id: str
    items: list[dict[str, Any]]
    base_totals: dict[str, Any]
    candidate_totals: dict[str, Any]
    base_scorecard_ids: list[str] = dataclasses.field(default_factory=list)
    candidate_scorecard_ids: list[str] = dataclasses.field(default_factory=list)
    candidate_id: str = ""

    def parents(self) -> list[str]:
        if self.base_scorecard_ids:
            return [*self.base_scorecard_ids, *self.candidate_scorecard_ids]
        return [self.base_scorecard_id, self.candidate_scorecard_id]


@dataclasses.dataclass(frozen=True)
class Decision(Value):
    """The keep rule applied to a comparison: `kept`, `dropped` or
    `undecided`, the rule as data, each condition's outcome, the items lost,
    and the reason in words. `comparison_id` is "" when there was no
    Comparison to read: the Decision is then undecided
    (decide.without_comparison)."""
    PREFIX: ClassVar[str] = "dc"
    NOT_CONTENT: ClassVar[tuple[str, ...]] = ("at",)
    comparison_id: str
    candidate_id: str
    result: str
    rule: dict[str, Any]
    aims: list[str]
    conditions: list[dict[str, Any]]
    lost: list[str]
    reason: str
    at: str = ""

    def parents(self) -> list[str]:
        # A Decision made with no Comparison (decide.without_comparison) names its candidate alone.
        return [x for x in (self.comparison_id, self.candidate_id) if x]


@dataclasses.dataclass(frozen=True)
class Check(Value):
    """Whether two tries of one model can be trusted as a measurement, read
    from the Comparison of their Scorecards (`R check`). It is not a Decision:
    it keeps or drops nothing. `result` is `valid`, `invalid` or `unverified`;
    `reasons` the conditions that failed (score_rules.check_failures, or why
    it was not verified); `numbers` what they were read from (the items, the
    unscored, the doubted, the flips and their range, each side's passes);
    `splits` each side's passed and scored per split, with the 95% range;
    `runs` the run names of each side, as the workflow named them. A check
    abandoned before both tries were measured has no Comparison
    (`comparison_id` is "")."""
    PREFIX: ClassVar[str] = "ck"
    NOT_CONTENT: ClassVar[tuple[str, ...]] = ("at",)
    comparison_id: str
    result: str
    reasons: list[str]
    numbers: dict[str, Any]
    splits: dict[str, dict[str, dict[str, Any]]]
    runs: dict[str, list[str]]
    at: str = ""

    def parents(self) -> list[str]:
        return [self.comparison_id] if self.comparison_id else []


@dataclasses.dataclass(frozen=True)
class Agreement(Value):
    """How far two Scorecards of the same items agree, where the scorer or the
    instrument differs (boxes/agree.py). Each side's verdicts are reduced to
    `pass`, `fail` or `undecided` by a named reading of its instrument
    (`a_reading`, `b_reading`). `items` give, per item, both statuses and both
    readings; `counts` how many pass on both, fail on both, pass only on A,
    pass only on B, are undecided on A and on B; `agree_share` the share that
    agree over the items decided on both sides (None with none). It decides
    nothing."""
    PREFIX: ClassVar[str] = "ag"
    a_scorecard_id: str
    b_scorecard_id: str
    a_instrument: str
    b_instrument: str
    a_reading: str
    b_reading: str
    items: list[dict[str, Any]]
    counts: dict[str, int]
    agree_share: float | None

    def parents(self) -> list[str]:
        return [self.a_scorecard_id, self.b_scorecard_id]
