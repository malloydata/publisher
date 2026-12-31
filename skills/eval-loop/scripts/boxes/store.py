"""The record under the boxes: each value written as rows, and read back by id. Stdlib only.

The rows are R's: the tables of record_schema.py, its writer (`record_io.write`, one CSV
batch per value, named by the value's id) and its reader (`record_io.read_rows`).
Where an existing table already holds a value it is used: a Measurement is a
`measurement` row and its `tool_call`, `search_target` and `search_hit`
rows; a Scorecard's verdicts are `verdict` rows, one table for every
instrument, and the search check's needs are `search_need` rows too; a Candidate is a
`candidate` row, its aims `candidate_target` rows and its diff a
`model_edit` row; a Decision is a `decision` row. What no table held has its
own table, appended to SCHEMA. Every row names the ids it came from.

Reading back returns a value equal to the one written (the tests check it).
"""
from __future__ import annotations

import contextlib
import dataclasses
import io
import json
import pathlib
from typing import Any, Iterable

from boxes import (compare_rules, instruments, keep_answer, measure_replay, measure_rules, measure_search, pin_rules,
                   propose_rules, score_rules, search_loop, values)
from boxes.compare import POOLED_FIELDS

import record_io  # noqa: E402
import record_schema  # noqa: E402
import record_text  # noqa: E402
import search_rows  # noqa: E402

# A verdict's flags: each a field that is True on it (the answer run's doubted golden).
FLAGS = ("doubted",)
# A verdict's fields with a column of their own; the rest is its `detail_json`.
VERDICT_COLUMNS = ("qid", "status", "score", "item_sha", "golden_sha")
# Where the record names what each value came from: per table, the column of
# its own id, the columns that name a parent, and the columns that hold a JSON
# list of parents. `lineage` reads these; values.Value.parents() is the same
# list, made from the value itself.
PARENT_COLUMNS = {
    "measurement": ("measurement_id", ("workload_id", "subject_id", "finishes"), ()),
    "scorecard": ("scorecard_id", ("measurement_id", "golden_id", "candidate_id", "scorer_id", "routes_id"), ()),
    "candidate": ("candidate_id", ("base_subject_id",), ()),
    "comparison": ("comparison_id", ("base_scorecard_id", "candidate_scorecard_id"),
                   ("base_scorecard_ids_json", "candidate_scorecard_ids_json")),
    # A Decision comes from its Comparison and from the Candidate it decides.
    "decision": ("decision_id", ("comparison_id", "candidate_id"), ()),
    "check": ("check_id", ("comparison_id",), ()),
    "finding": ("finding_id", ("scorecard_id", "measurement_id", "subject_id"), ()),
    "agreement": ("agreement_id", ("a_scorecard_id", "b_scorecard_id"), ()),
    "routes": ("routes_id", ("workload_id", "subject_id"), ()),
}


def j(x: Any) -> str:
    return json.dumps(x, sort_keys=True, ensure_ascii=False)


def typed(table: str, row: dict[str, str]) -> dict[str, Any]:
    """A row as read back (all text) in its SCHEMA types. An empty integer,
    double or boolean is None; an empty text stays ""."""
    types = {c: t for c, t, _ in record_schema.kind_of(table)[1]}
    out: dict[str, Any] = {}
    for k, v in row.items():
        t = types.get(k)
        if t in ("integer", "double", "boolean") and v == "":
            out[k] = None
        elif t == "integer":
            out[k] = int(v)
        elif t == "double":
            out[k] = float(v)
        elif t == "boolean":
            out[k] = v == "true"
        else:
            out[k] = v
    return out


# A flip's item as finding_item columns (record_schema.SCHEMA["finding_item"]).
FLIP_ITEM = ("check_n", "run_a", "run_b", "split", "verdict_a", "verdict_b", "dimension")


def answer_item(event: dict[str, Any] | None) -> dict[str, Any]:
    """An answer item's columns (boxes/measure_answer.item_summary), imported
    here: measure_answer reads the answerer's harness, which no other row needs."""
    from boxes import measure_answer
    return measure_answer.item_summary(event)


def try_runs(k: values.Check, bookkeeping: dict[str, Any], target: str) -> list[dict[str, Any]]:
    """A Check's runs, one row each: its tries' runs in order (record_schema.SCHEMA["check_try_run"])."""
    return [{"workflow_run_id": bookkeeping.get("workflow_run_id"), "target": target,
             "check_n": bookkeeping.get("check_n"), "side": side, "position": n, "run_id": run}
            for side in ("a", "b") for n, run in enumerate((k.runs or {}).get(side) or [])]


def try_splits(k: values.Check, bookkeeping: dict[str, Any], target: str) -> list[dict[str, Any]]:
    """A Check's pass rate per try and split, one row each (record_schema.SCHEMA["check_try_split"])."""
    return [{"workflow_run_id": bookkeeping.get("workflow_run_id"), "target": target,
             "check_n": bookkeeping.get("check_n"), "side": side, "split": split,
             **{c: (x or {}).get(c) for c in ("passed", "scored", "low", "high")}}
            for side in ("a", "b") for split, x in sorted(((k.splits or {}).get(side) or {}).items())]


def decision_reason(d: values.Decision) -> str:
    """A Decision's reason code: Decide's own reading (decide.reason_code)."""
    from boxes import decide
    return decide.reason_code(d)


def written_reason(d: values.Decision) -> str:
    """The reason a person or agent wrote for a Decision, when its rule asked
    for one and it was kept on it: the rule carries it (the answer rule's
    `explanation`). "" otherwise. The rule's own words are `d.reason`."""
    if d.result != "kept":
        return ""
    return next((str((x.get("params") or {}).get("explanation") or "").strip()
                 for x in d.rule.get("conditions") or [] if (x.get("params") or {}).get("explanation")), "")


def route_rows(items: list[dict[str, Any]], own: dict[str, Any]) -> list[dict[str, Any]]:
    """A Routes value's items as `route` rows: one per route, or one with `seq` 0 for a question with
    none. `own` are the columns every row of the value carries (its id and target); the value's own
    columns are its `routes` row."""
    j = lambda x: json.dumps(x, sort_keys=True, ensure_ascii=False)  # noqa: E731
    rows = []
    for it in items:
        base = {**own, "qid": it["qid"], "golden_sha": it.get("golden_sha") or "",
                "question_state": it.get("state") or "", "missing_json": j(it.get("missing") or []),
                "checked_at": it.get("checked_at") or ""}
        routes = it.get("routes") or []
        if not routes:
            rows.append({**base, "seq": 0, "query": "", "reading": None, "source": "", "view": "",
                         "joins": "", "fields_json": "[]", "needs_json": "[]", "state": "", "why_state": "",
                         "origin": "", "origin_from": "", "sent_to": "", "built": "", "attested_by": ""})
        for n, x in enumerate(routes, 1):
            rows.append({**base, "seq": n, "query": x.get("query") or "", "reading": x.get("reading"),
                         "source": x.get("source") or "", "view": x.get("view") or "",
                         "joins": ",".join(x.get("joins") or []), "fields_json": j(x.get("fields") or []),
                         "needs_json": j(x.get("needs") or []), "state": x.get("state") or "",
                         "why_state": x.get("note") or "",
                         # Where the route came from, and for a copy the file its query went to and
                         # how the copy is built on its source (golden_rules.ROUTE_ORIGINS).
                         "origin": x.get("origin") or "", "origin_from": x.get("from") or "",
                         "sent_to": x.get("model_path") or "", "built": x.get("built") or "",
                         "attested_by": x.get("attested_by") or ""})
    return rows


def route_items(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """`route_rows` read back: one Routes value's `route` rows as its items, by question. A CSV holds its
    numbers as text."""
    items: dict[str, dict[str, Any]] = {}
    for x in sorted(rows, key=lambda x: (x["qid"], int(x.get("seq") or 0))):
        it = items.setdefault(x["qid"], {"qid": x["qid"], "golden_sha": x["golden_sha"],
                                         "state": x["question_state"], "routes": [],
                                         "missing": json.loads(x["missing_json"] or "[]"),
                                         **({"checked_at": x["checked_at"]} if x.get("checked_at") else {})})
        if x.get("query"):
            it["routes"].append({"query": x["query"], "reading": int(x["reading"]) if x["reading"] not in (None, "")
                                 else None, "source": x["source"],
                                 "view": x["view"], "joins": [y for y in (x["joins"] or "").split(",") if y],
                                 "fields": json.loads(x["fields_json"] or "[]"),
                                 "needs": json.loads(x["needs_json"] or "[]"), "state": x["state"],
                                 "note": x["why_state"],
                                 **{k: x[c] for k, c in (("origin", "origin"), ("from", "origin_from"),
                                                         ("model_path", "sent_to"), ("built", "built"),
                                                         ("attested_by", "attested_by"))
                                    if x.get(c)}})
    return list(items.values())


def call_rows(run_id: str, target: str, events: list[dict[str, Any]]) -> dict[str, list[dict[str, Any]]]:
    """A Measurement's get_context calls as `tool_call`, `search_target` and `search_hit` rows under
    `run_id`: the rows an answer run writes for what each search returned, with the two columns that read
    a golden (is_required, required_returned) left empty, because Measure has no golden."""
    tables = search_rows.rows(events, {})
    for r in tables["search_target"]:
        r["required_returned"] = None
        r["search_text"] = record_text.clip("search_target", "search_text", r["search_text"])
    for r in tables["search_hit"]:
        r["is_required"] = None
    for r in tables["tool_call"]:
        r["arguments"] = record_text.clip("tool_call", "arguments", r["arguments"])
        r["error"] = record_text.clip("tool_call", "error", r["error"])
    return {t: [{"run_id": run_id, "target": target, **r} for r in tables[t]]
            for t in ("tool_call", "search_target", "search_hit")}


def candidate_rows(run_id: str, target: str, events: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The candidates of each traced call (measure_rules.trace_of) as `search_candidate` rows, the call named
    as its `tool_call` row is: by question, attempt and its place among the attempt's tool calls."""
    seq: dict[tuple, int] = {}
    out = []
    for e in events:
        if e.get("kind") != "tool_call":
            continue
        key = (e.get("qid"), e.get("sample") or 0)
        seq[key] = seq.get(key, 0) + 1
        trace = e.get("trace")
        if not isinstance(trace, dict):
            continue
        for t in trace.get("targets") or []:
            for c in t.get("candidates") or []:
                kind, _, rest = str(c.get("id") or "").partition(":")
                source, _, field = rest.partition(":")
                out.append({"run_id": run_id, "target": target, "qid": e.get("qid"), "attempt": e.get("sample") or 0,
                            "seq": seq[key], "target_index": t.get("index"), "target_type": t.get("type"),
                            "target_text": record_text.clip("search_candidate", "target_text", t.get("text")),
                            "picking": trace.get("picking"), "fused_rank": c.get("rank"), "entity_id": c.get("id"),
                            "kind": kind, "source": source, "field": field, "cosine": c.get("cosine"),
                            "facet": c.get("facet"), "cosine_rank": c.get("cosine_rank"), "bm25": c.get("bm25"),
                            "keyword_rank": c.get("keyword_rank"), "kept": bool(c.get("kept")),
                            "served": bool(c.get("served")), "for_target": c.get("for_target"),
                            "picked_by_model": c.get("picked_by_model"),
                            "cut_by": c.get("cut_by") or ""})
    return out


def decision_items(questions: list[dict], items: list[dict], names: dict) -> list[dict]:
    """A decision's reading of each question as its decision_item rows, with
    how the question changed (compare_rules.question_change) over the tries
    its Comparison item pooled on each side. `names` holds the rows' own
    columns (the candidate, the round, the Comparison)."""

    def tally(i: dict, side: str) -> tuple | None:
        try:
            t, p, f = (int(float(i[f"{side}_{k}"])) for k in ("tries", "passes", "fails"))
        except (KeyError, TypeError, ValueError):
            return None
        return (p, f, t)
    by_qid = {i.get("qid"): i for i in items or []}
    return [{**names, **q, "change": compare_rules.question_change(
                q.get("role"), tally(by_qid.get(q["qid"]) or {}, "base"), tally(by_qid.get(q["qid"]) or {}, "candidate"))}
            for q in questions]


class NoVerdicts(SystemExit):
    """A Scorecard or a Comparison whose row is here and whose questions are not, or not all: a question left out
    could be one that was lost."""

    def __init__(self, what: str, n: int, here: int, where: list[pathlib.Path]):
        self.why = f"{what} is of {n} question(s), and {here} of {n} are here ({' or '.join(map(str, where))})."
        super().__init__(f"Refused: {self.why}\n"
                         f"Fix: name the folder that holds every row of its workflow run")


class Store:
    def __init__(self, out: pathlib.Path, target: str, quiet: bool = True, workflow_run_id: str = "",
                 also: Iterable[pathlib.Path] = ()):
        self.out = pathlib.Path(out)
        # Folders of rows read beside `out` and never written: the stored rows a resumed run was rebuilt from.
        self.also = [pathlib.Path(d) for d in also]
        self.target = target
        # The workflow run that wrote these values, when R writes them; box.py writes none.
        self.workflow_run_id = workflow_run_id
        # R prints each batch's load line, as for every row it writes; box.py prints its own line.
        self.quiet = quiet

    # ------------------------------------------------------------ write
    def put(self, table: str, batch: str, rows: list[dict[str, Any]]) -> None:
        if self.workflow_run_id:
            rows = [{**r, "workflow_run_id": r.get("workflow_run_id") or self.workflow_run_id} for r in rows]
        # record_io.write prints a load line per batch for R's hosted loads; the
        # boxes print their own line, so it is kept off the terminal.
        if not self.quiet:
            record_io.write(self.out, table, batch, rows, strict=False)
            return
        with contextlib.redirect_stdout(io.StringIO()):
            record_io.write(self.out, table, batch, rows, strict=False)

    def rows(self, table: str, **where: str) -> list[dict[str, Any]]:
        # One row per key, the one in `out` before one of another folder.
        by_key: dict[Any, dict[str, str]] = {}
        for d in [*self.also, self.out]:
            for r in record_io.read_rows(d, table, **where) if d.is_dir() else []:
                k = (r["key"], r.get("revision")) if r.get("key") else (str(d), len(by_key))
                by_key.pop(k, None)
                by_key[k] = r
        got = [typed(table, r) for r in by_key.values()]
        return sorted(got, key=lambda r: r.get("seq") or 0) if got and "seq" in got[0] else got

    def one(self, table: str, what: str, **where: str) -> dict[str, Any]:
        got = self.rows(table, **where)
        if not got:
            k, v = next(iter(where.items()))
            raise SystemExit(f"Refused: no {what} {v} in {' or '.join(map(str, [self.out, *self.also]))} "
                             f"(table {table}).\n"
                             f"Fix: pass an id an earlier step printed, with the same --record.")
        return got[-1]

    def write_workload(self, w: values.Workload) -> str:
        """One batch per items and keys version: a Workload pinned again after a golden repair keeps its id
        and adds a second batch beside the first."""
        batch = f"{w.id}_{w.goldens_version[:8]}" if w.goldens_version else w.id
        shas = {x["qid"]: x for x in w.shas}
        self.put("workload", batch, [{"workload_id": w.id, "target": self.target, "set_sha": w.version,
                                      "set_name": w.set_name, "set_dir": w.set_dir, "items": len(w.items),
                                      "at": record_io.now(), "items_version": w.items_version,
                                      "goldens_version": w.goldens_version}])
        self.put("workload_item", batch, [{"workload_id": w.id, "target": self.target, "qid": it["qid"], "seq": n,
                                           "item_json": j(it), "goldens_version": w.goldens_version,
                                           "set_sha": w.version,
                                           "item_sha": shas.get(it["qid"], {}).get("item_sha"),
                                           "golden_sha": shas.get(it["qid"], {}).get("golden_sha"),
                                           "split": it.get("split"), "working": search_loop.is_working(it)}
                                          for n, it in enumerate(w.items, 1)])
        return w.id

    def write_subject(self, s: values.Subject) -> str:
        self.put("subject", s.id, [{"subject_id": s.id, "target": self.target, "content_hash": s.content_hash,
                                    "environment": s.environment, "package": s.package,
                                    "model_path": s.model_path, "mcp_url": s.mcp_url, "publisher": s.publisher,
                                    "search_mode": s.search_mode, "gate": s.gate, "version_id": s.version_id,
                                    "at": record_io.now(), "model_repo": s.model_repo, "model_commit": s.model_commit,
                                    "model_diff": s.model_diff, "model_diff_sha": s.model_diff_sha,
                                    "model_untracked_json": j(s.model_untracked) if s.model_untracked else ""}])
        return s.id

    def write_subject_fields(self, subject_id: str, fields: list[dict[str, Any]]) -> None:
        """The served model's fields as Pin read them, one batch named by the Subject."""
        self.put("subject_field", subject_id, [{"subject_id": subject_id, "target": self.target, **f}
                                               for f in fields])

    def keep_subject_fields(self, subject_id: str, fields: list[dict[str, Any]] | None) -> None:
        """Store the fields Pin read for a Subject when it has none yet. Fields stored with no word on the
        model's joins (score_rules.joins_of: the entities route was not read that day, or the rows are from
        before a row said) are replaced by a reading that has it, and never the other way."""
        from boxes import score_rules
        if not fields:
            return
        stored = self.subject_fields(subject_id)
        if stored is None or (score_rules.joins_of(stored) is None and score_rules.joins_of(fields) is not None):
            self.write_subject_fields(subject_id, fields)

    def subject_fields(self, subject_id: str) -> list[dict[str, Any]] | None:
        """The fields Pin stored for a Subject, or None when it stored none."""
        return [{**{k: r[k] for k in ("model_path", "source", "name", "kind", "described", "indexed")},
                 # Its doc and the sentences the server's word list files as rules, when Pin read them. For a
                 # field reached through a join, the source its first join reads, and on every field whether
                 # Pin could read the joins at all (score_rules.joins_of).
                 **{k: r[k] for k in ("doc", "rule_sentences", "rule_words", "joined_source", "joins_read")
                    if r.get(k)}}
                for r in self.rows("subject_field", subject_id=subject_id)] or None

    def fields_of_version(self, subject_id: str, content_hash: str | None = None) -> list[dict[str, Any]] | None:
        """The fields of a Subject's model version: those Pin stored for it, else those stored for another
        Subject of the same content (an answer run's Subject and the search check's pin of the same model
        are two Subjects, and the fields are stored once). None when no Subject of that content has any."""
        got = self.subject_fields(subject_id)
        if got:
            return got
        content = content_hash or next((r.get("content_hash") for r in self.rows("subject", subject_id=subject_id)),
                                       None)
        if not content:
            return None
        return next((fs for fs in (self.subject_fields(r["subject_id"])
                                   for r in self.rows("subject", content_hash=content)) if fs), None)

    def write_routes(self, r: values.Routes) -> str:
        """A Routes value as its `routes` row (its workload, subject, content hash and when it was stored) and
        its `route` rows: one per route, and one with no query for a question with no route. The items are
        written first and the `routes` row last: a reader finds a Routes value by its row, so a write cut off
        between the two leaves items no reader finds, never a value with none."""
        self.put("route", r.id, route_rows(r.items, {"routes_id": r.id, "target": self.target}))
        self.put("routes", r.id, [{"routes_id": r.id, "target": self.target, "workload_id": r.workload_id,
                                   "subject_id": r.subject_id, "content_hash": r.content_hash, "at": record_io.now()}])
        return r.id

    def routes_of(self, workload_id: str | None, subject_id: str) -> values.Routes | None:
        """The newest Routes stored for this subject (and this workload, when
        named), or None. With no workload named it may be another set's: a
        reader keeps the questions it shares (pin.of_these_questions)."""
        got = pin_rules.newest_routes(self.rows("routes", subject_id=subject_id), subject_id, workload_id)
        return self.routes(got["routes_id"]) if got else None

    def routes(self, rid: str) -> values.Routes:
        head = self.one("routes", "routes", routes_id=rid)
        got = self.rows("route", routes_id=rid)
        return values.read_as(values.Routes(workload_id=head["workload_id"], subject_id=head["subject_id"],
                                            content_hash=head["content_hash"], items=route_items(got)), rid)

    # The tables that hold what a run measured under the run's label: the rows the run made again writes over,
    # so the first run's are copied under its new name. The label's other rows stay. A candidate_run, check_try_run
    # or run_copy row names the label as the run of a check or a change, which the new run is. A person's or a
    # check's judgement of the first run (answer_override, measurement_void, judge_check) cannot follow it, as a
    # keyed row cannot be taken off the label: R refuses to measure such a label again (set_aside_unfinished).
    REPLACED_RUN_TABLES = ("measurement", "measurement_item", "query_run", "replay_call", "tool_call",
                           "search_target", "search_hit", "search_candidate", "message", "host_build",
                           "host_build_unit")

    def keep_replaced(self, label: str, measurement_id: str, started_at: str | None) -> str | None:
        """Before a run's label is recorded with the Measurement
        `measurement_id`, which started at `started_at`: when the label
        already holds a Measurement of another run (it started at another
        time), store that one again under `<label>-<k>`, and return the name.
        R measures a label twice when the first run did not finish: it moves
        the run's folder to set-aside/<label>-<k> and makes the run again.
        Writing the label's row over left the first Measurement's Scorecard,
        verdicts and search rows naming a Measurement with no row (paid run
        10), and a reader that joined them to the label took them for the new
        run's.

        The same run recorded again (after a recovery, or by a resume) is not
        another run: it started when the stored one did, and its row is
        written over as before. A Measurement's id cannot tell the two apart,
        because it holds the time the run was recorded.

        The row keeps what was measured and how it ended. It drops the check
        and the try it was for: those are the label's. A Measurement already
        stored under another name is not stored again. R calls this before it
        writes any row of the new run (record_measurement), since some of them
        are written before the new Measurement exists; `measurement_id` is then
        empty."""
        stored = self.rows("measurement")
        mine = [r for r in stored if r["run_id"] == label and r.get("measurement_id")]
        if not mine or mine[-1]["measurement_id"] in (measurement_id, label):
            return None
        was = str(mine[-1].get("started_at") or "")
        if not was or not started_at or measure_rules.instant(was) == measure_rules.instant(str(started_at)):
            return None
        if any(r["run_id"] != label and r.get("measurement_id") == mine[-1]["measurement_id"] for r in stored):
            return None
        taken, k = {r["run_id"] for r in stored}, 1
        while f"{label}-{k}" in taken:
            k += 1
        aside = f"{label}-{k}"

        def again(table: str, r: dict[str, Any], **change: Any) -> dict[str, Any]:
            # A row as it was read (with the key column a reader adds) is written as the table's own columns.
            return {**{c: r.get(c) for c in record_schema.columns(table)[1:]}, "run_id": aside, **change}
        # The items first and the Measurement's row last: a copy cut off before its row is copied again whole
        # by the next try (it finds no row under another name), where a row written first would stop it.
        for table in self.REPLACED_RUN_TABLES[1:]:
            self.put(table, aside, [again(table, r) for r in self.rows(table, run_id=label)])
        self.put("measurement", aside, [again("measurement", mine[-1], check_n=None, side="")])
        return aside

    def write_measurement(self, m: values.Measurement, s: values.Subject, w: values.Workload,
                          run_id: str = "", bookkeeping: dict[str, Any] | None = None,
                          searches: bool = True, batch: str = "") -> str:
        """The Measurement as a `measurement` row and its `measurement_item`
        rows. `run_id` is the name the workflow gives the run (R's run label);
        box.py names it by its id. `bookkeeping` adds R's columns that say which
        workflow step measured it (role, check, side, ...). `searches` False
        leaves the search rows to a writer that has them already (R). `batch`
        is R's batch name for the row, which `R begin --resume` reads."""
        rid = run_id or m.id
        if run_id:
            self.keep_replaced(rid, m.id, m.started_at)
        own = {"run_id": rid, "measurement_id": m.id, "target": self.target,
               "kind": instruments.get(m.instrument).loop, "content_hash": s.content_hash,
               "set_sha": w.version, "retrieval_mode": m.search_mode, "started_at": m.started_at,
               "ended_at": m.ended_at, "status": "complete" if m.finished else "incomplete",
               "package": s.package, "environment": s.environment, "host": record_io.host_of(s.publisher),
               "full": m.finished, "instrument": m.instrument, "subject_id": m.subject_id,
               "workload_id": m.workload_id, "settings_json": j(m.settings) if m.settings else "",
               "finishes": m.finishes, "server_release": m.settings.get("serverRelease") or "",
               # Who made the row, said when it is written (measure_rules.MADE_BY): the workflow that named
               # the run, or a box alone. A row a script stores later under a run's name says `run` too, and
               # is told apart by its start time (measure_rules.made_by, `after_run`).
               "made_by": "run" if run_id else "box"}
        self.put("measurement", batch or rid, [{**own, **(bookkeeping or {}),
                                       # The Measurement's own fields win: what is read back is the value
                                       # written (its search mode is its Subject's, whatever the run's pin said).
                                       **{k: own[k] for k in ("run_id", "measurement_id", "instrument",
                                                              "subject_id", "workload_id", "settings_json",
                                                              "retrieval_mode")}}])
        self.put("measurement_item", rid, [{
            "run_id": rid, "target": self.target, "qid": it["qid"], "seq": n, "latency_s": it["latency_s"],
            "error": it["error"], "request_json": j(it["request"]), "event_json": j(it["event"]),
            **(measure_search.item_summary(it["request"], it["event"]) if m.instrument == measure_search.INSTRUMENT
               else answer_item(it["event"]) if m.instrument == "answer"
               else measure_replay.item_summary(it["event"]) if m.instrument == measure_replay.INSTRUMENT else {})}
            for n, it in enumerate(m.items, 1)])
        if m.instrument == measure_replay.INSTRUMENT:
            self.put("replay_call", rid, [{"run_id": rid, "target": self.target, "qid": it["qid"], **c}
                                          for it in m.items for c in measure_replay.call_rows(it["event"])])
        # Each query an answer ran (ME1), one row each.
        self.put("query_run", rid, [{
            "run_id": rid, "target": self.target, "qid": it["qid"], "seq": q.get("seq") or n,
            "query": record_text.clip("query_run", "query", q.get("query")), "model_path": q.get("model_path"),
            "source": q.get("source"), "view": q.get("view"), "joins": ",".join(q.get("joins") or []),
            "fields_json": j(q.get("fields") or []), "failed": bool(q.get("failed")),
            "error": record_text.clip("query_run", "error", q.get("error")), "final": bool(q.get("final")),
            "known": bool(q.get("known"))}
            for it in m.items for n, q in enumerate((it.get("event") or {}).get("query_records") or [], 1)])
        if not searches:
            return m.id
        # The rows an answer run writes for what each search returned, with
        # the two columns that read a golden (is_required, required_returned)
        # left empty: Measure has no golden. Score writes the needs.
        # A search check's item holds several tries of several calls: each call is a row, its `attempt`
        # the try it belongs to (1 is the first) and its `seq` its place in that try.
        events = [e for it in m.items for e in measure_search.events_of(it)] \
            if m.instrument == measure_search.INSTRUMENT else [it["event"] for it in m.items if it["event"]]
        for t, rows in call_rows(m.id, self.target, events).items():
            self.put(t, m.id, rows)
        if m.instrument == measure_search.INSTRUMENT:
            # The server's own trace of each call, when it sent one: a row per candidate.
            self.put("search_candidate", m.id, candidate_rows(m.id, self.target, events))
        return m.id

    def write_scorecard(self, sc: values.Scorecard) -> str:
        inst = instruments.get(sc.instrument)
        t = sc.totals
        self.put("scorecard", sc.id, [{
            "scorecard_id": sc.id, "target": self.target, "measurement_id": sc.measurement_id,
            "golden_id": sc.golden_id, "candidate_id": sc.candidate_id, "workload_id": sc.workload_id,
            "workload_version": sc.workload_version,
            "subject_id": sc.subject_id, "instrument": sc.instrument, "search_mode": sc.search_mode,
            "statuses_json": j(sc.statuses), "totals_json": j(t), "items": t.get("items"),
            "undecided": t.get("undecided"), "at": sc.at,
            "scorer_id": sc.scorer_id, "items_version": sc.items_version, "goldens_version": sc.goldens_version,
            "routes_id": sc.routes_id,
            # A search Scorecard's items by search outcome (score_rules.SEARCH_STATUSES), and how it was ranked.
            **{k: t.get(k) for k in (*score_rules.SEARCH_STATUSES, "search_outcome_score", "ranked_by", "picked_by")},
            # What the check cost the server's model: the calls and tokens its answers reported (empty: none said).
            **{k: t.get(k) for k in ("model_calls", "model_tokens_in", "model_tokens_out")}}])
        self.put("verdict", sc.id, [{
            "scorecard_id": sc.id, "measurement_id": sc.measurement_id, "target": self.target,
            "instrument": sc.instrument, "qid": v["qid"], "seq": n, "status": v["status"], "score": v["score"],
            "flags": ",".join(f for f in FLAGS if v.get(f)), "item_sha": v.get("item_sha"),
            "golden_sha": v.get("golden_sha"),
            "detail_json": j({k: x for k, x in inst.detail_out(v).items() if k not in VERDICT_COLUMNS}),
            "found": v["status"] in score_rules.SEARCH_FOUND if sc.instrument == measure_search.INSTRUMENT else None,
            **inst.columns(v)}
            for n, v in enumerate(sc.items, 1)])
        extra = inst.extra_rows(sc)
        if extra.get("search_try"):
            # An answer run's own try is named for its run, so it pairs with the search check's try of that
            # run; and each try says whether its question is a working one.
            own = next((r.get("run_id") for r in self.rows("measurement", measurement_id=sc.measurement_id)), "") \
                if sc.instrument != measure_search.INSTRUMENT else ""
            extra["search_try"] = [{**r, "run": r.get("run") or own or "", "working": search_loop.is_working(r)}
                                   for r in extra["search_try"]]
        for table, rows in extra.items():
            self.put(table, sc.id, [{**r, "target": self.target} for r in rows])
        return sc.id

    def write_scorer(self, s: values.Scorer) -> str:
        self.put("scorer", s.id, [{
            "scorer_id": s.id, "target": self.target, "instrument": s.instrument,
            "judge_model": s.settings.get("judgeModel"), "method": s.settings.get("method"),
            "credits": ",".join(s.settings.get("credits") or []), "settings_json": j(s.settings),
            "at": record_io.now()}])
        return s.id

    def scorer(self, sid: str) -> values.Scorer:
        r = self.one("scorer", "scorer", scorer_id=sid)
        return values.read_as(values.Scorer(instrument=r["instrument"], settings=json.loads(r["settings_json"])), sid)

    def write_candidate(self, c: values.Candidate) -> str:
        diff = c.diff
        self.put("candidate", c.id, [{"candidate_id": c.id, "target": self.target,
                                      "kind": "latency" if c.tables else "quality", "title": c.title,
                                      "base_subject_id": c.base_subject_id,
                                      "tables_json": j(c.tables) if c.tables else "",
                                      "edit_kind": c.edit_kind, "attested_source": c.attested_source,
                                      # A define edit with no attested source: flagged, with its reason.
                                      **({"gates": propose_rules.UNATTESTED_GATE, "why": c.unattested_why}
                                         if propose_rules.unattested(c.edit_kind, c.attested_source) else {})}])
        self.put("candidate_target", c.id, [{"candidate_id": c.id, "target": self.target, "qid": q}
                                            for q in c.aims])
        self.put("model_edit", c.id, [{
            "edit_id": c.id, "candidate_id": c.id, "target": self.target, "kind": "candidate",
            "at": record_io.now(), "diff": diff, "diff_bytes": len(diff.encode()), "truncated": False,
            "added": sum(1 for l in diff.splitlines() if l.startswith("+") and not l.startswith("+++")),
            "removed": sum(1 for l in diff.splitlines() if l.startswith("-") and not l.startswith("---"))}])
        return c.id

    def write_comparison(self, c: values.Comparison, bookkeeping: dict[str, Any] | None = None) -> str:
        """A Comparison as its row and its items' rows. `bookkeeping`: the
        workflow's names for it (a latency confirm's candidate_id, run
        labels and base_kind, record_schema.SCHEMA["comparison"])."""
        count = {w: sum(1 for i in c.items if i["moved"] == w)
                 for w in ("gained", "lost", "same", "undecided", "set_aside")}
        self.put("comparison", c.id, [{
            "comparison_id": c.id, "target": self.target, "base_scorecard_id": c.base_scorecard_id,
            "candidate_scorecard_id": c.candidate_scorecard_id, "base_subject_id": c.base_subject_id,
            "candidate_subject_id": c.candidate_subject_id, "instrument": c.instrument,
            "workload_version": c.workload_version, "search_mode": c.search_mode, **count,
            "base_totals_json": j(c.base_totals), "candidate_totals_json": j(c.candidate_totals),
            "at": record_io.now(),
            "base_scorecard_ids_json": j(c.base_scorecard_ids) if c.base_scorecard_ids else "",
            "candidate_scorecard_ids_json": j(c.candidate_scorecard_ids) if c.candidate_scorecard_ids else "",
            # The Candidate it is of: the one its candidate Scorecard names, or the workflow's (bookkeeping).
            "candidate_id": c.candidate_id,
            **(bookkeeping or {})}])
        self.put("comparison_item", c.id, [{"comparison_id": c.id, "target": self.target, "seq": n,
                                            **{k: j(v) if isinstance(v, list) else v for k, v in i.items()}}
                                           for n, i in enumerate(c.items, 1)])
        return c.id

    def write_decision(self, d: values.Decision, c: values.Comparison | None, loop: dict[str, Any] | None = None,
                       *, round: int | None = None, batch: str = "", keep: dict[str, Any] | None = None,
                       workflow: dict[str, Any] | None = None) -> str:
        """THE ONE WRITER OF A DECISION. Every caller stores its Decision here:
        `box.py decide` and `redo`, `R decide` (the keep rule, the confirm
        check, the edits its answer check covered), `R measure --search`
        and `R measure --confirm`. So every decision
        row has the same shape, whoever made it:

          the Decision's id, its Comparison's and its Candidate's (the
          Comparison's row names both lists of Scorecards);
          the rule whole (`rule_json`), its name and its version
          (`rule_version`), the candidate's aims (`aims_json`), and every
          condition with its outcome (`conditions_json`);
          the result, its reason code (decide.reason_code), the rule's own
          words (`detail`), and the reason a person or agent wrote when the
          rule asked for one (`explanation`, read from the rule);
          what the instrument adds (instruments.Instrument.decision_columns:
          the answer run's score and each question's role, also written as
          decision_item rows).

        `c` is None for a Decision made with no Comparison
        (decide.without_comparison). `keep` is the answer keep rule's reading
        of `c` when the caller holds it (keep_answer.read). `round` is the
        workflow's own number for it (R counts a candidate's rounds of
        reruns); without one it is the candidate's next. `batch` is the
        workflow's name for the rows' file. `loop` is the search loop's
        standing after a change kept at the search check (search_loop.bar).
        `workflow` is what only the workflow knows, written beside it by this
        call: `rerun_plan` (the round of reruns the decision asks for), and
        `questions`, {qid: {"flip_title", "finding"}} added to each
        question's reading."""
        if not d.candidate_id:
            raise SystemExit("Refused: a decision is stored under the candidate it decides, and none was named.\n"
                             "Fix: record the change with `box.py candidate` and pass --candidate.")
        earlier = [r for r in self.rows("decision", candidate_id=d.candidate_id) if r.get("decision_id") != d.id]
        if round is None:
            round = max((r["round"] for r in earlier if r.get("round") is not None), default=0) + 1
        instrument = c.instrument if c is not None else d.rule.get("instrument") or ""
        own = instruments.get(instrument).decision_columns if instrument in instruments.NAMES else None
        extra = dict(own(d, c, keep)) if own is not None and c is not None else {}
        questions = extra.pop("questions", None)
        triggers = extra.pop("explain_triggers", None)
        gained = sum(1 for i in c.items if i["moved"] == "gained") if c is not None else 0
        work = workflow or {}
        if questions is not None:
            more = work.get("questions") or {}
            questions = [{"qid": q["qid"], "role": q.get("role") if q.get("role") in record_schema.DECISION_ROLES else "other",
                          "moved": q.get("moved") if q.get("moved") in record_schema.DECISION_MOVES else "",
                          "flip": q.get("flip") or "", "flip_title": (more.get(q["qid"]) or {}).get("flip_title"),
                          "finding": (more.get(q["qid"]) or {}).get("finding")} for q in questions]
        plan = work.get("rerun_plan")
        self.put("decision", batch or d.id, [{
            "candidate_id": d.candidate_id, "target": self.target, "round": round, "at": d.at,
            "rule": d.rule["name"], "rule_version": d.rule.get("version"), "result": d.result,
            "reason": decision_reason(d),
            "failed_rules": ",".join(x["name"] for x in d.conditions if x["held"] is False),
            "gained": gained, "lost": len(d.lost), "net": gained - len(d.lost),
            "regressions": ",".join(d.lost), **extra,
            "explain_triggers": ",".join(k for k in record_schema.EXPLAIN_TRIGGERS if k in (triggers or [])),
            "explanation": record_text.clip("decision", "explanation", written_reason(d)),
            "detail": record_text.clip("decision", "detail", d.reason), "decision_id": d.id,
            "comparison_id": d.comparison_id, "instrument": instrument,
            "rule_json": j(d.rule), "conditions_json": j(d.conditions), "aims_json": j(d.aims),
            "lost_json": j(d.lost),
            "questions_json": json.dumps(questions) if questions is not None else None,
            "rerun_plan_json": json.dumps({k: v for k, v in plan.items() if k != "done"}) if plan else None,
            **(loop or {})}])
        if questions:
            self.put("decision_item", batch or d.id, decision_items(
                questions, c.items if c is not None else [],
                {"candidate_id": d.candidate_id, "target": self.target, "round": round,
                 "comparison_id": d.comparison_id}))
        return d.id

    # A check's numbers, each a column of its row (record_schema.SCHEMA["check"]).
    CHECK_NUMBERS = ("cases", "unscored", "no_golden", "doubted", "compared", "flips", "run_failed_flips",
                     "passed_a", "passed_b", "flip_low", "flip_high")

    def write_check(self, k: values.Check, batch: str, bookkeeping: dict[str, Any]) -> str:
        """A Check as its row, under the workflow's names for it
        (`bookkeeping`: workflow_run_id, check_n, role, candidate_id)."""
        self.put("check", batch, [{
            **bookkeeping, "target": self.target, "check_id": k.id, "comparison_id": k.comparison_id,
            "result": k.result, "reasons": ",".join(k.reasons), "at": k.at,
            **{n: k.numbers.get(n) for n in self.CHECK_NUMBERS},
            "splits_json": j(k.splits), "runs_json": j(k.runs)}])
        self.put("check_try_run", batch, try_runs(k, bookkeeping, self.target))
        self.put("check_try_split", batch, try_splits(k, bookkeeping, self.target))
        return k.id

    def check(self, row: dict[str, Any]) -> values.Check:
        """A Check from its row (read_rows or self.rows)."""
        return values.Check(
            comparison_id=row.get("comparison_id") or "", result=row["result"],
            reasons=[x for x in (row.get("reasons") or "").split(",") if x],
            numbers={n: row[n] for n in self.CHECK_NUMBERS if row.get(n) not in (None, "")},
            splits=json.loads(row.get("splits_json") or "{}"), runs=json.loads(row.get("runs_json") or "{}"),
            at=row.get("at") or "")

    def write_agreement(self, g: values.Agreement) -> str:
        self.put("agreement", g.id, [{
            "agreement_id": g.id, "target": self.target, "a_scorecard_id": g.a_scorecard_id,
            "b_scorecard_id": g.b_scorecard_id, "a_instrument": g.a_instrument, "b_instrument": g.b_instrument,
            "a_reading": g.a_reading, "b_reading": g.b_reading, **g.counts, "agree_share": g.agree_share,
            "at": record_io.now()}])
        self.put("agreement_item", g.id, [{"agreement_id": g.id, "target": self.target, "seq": n, **i}
                                          for n, i in enumerate(g.items, 1)])
        return g.id

    def agreement(self, aid: str) -> values.Agreement:
        r = self.one("agreement", "agreement", agreement_id=aid)
        items = [{"qid": i["qid"], "a_status": i["a_status"] or None, "b_status": i["b_status"] or None,
                  "a": i["a"], "b": i["b"]} for i in self.rows("agreement_item", agreement_id=aid)]
        return values.read_as(values.Agreement(
            a_scorecard_id=r["a_scorecard_id"], b_scorecard_id=r["b_scorecard_id"], a_instrument=r["a_instrument"],
            b_instrument=r["b_instrument"], a_reading=r["a_reading"], b_reading=r["b_reading"], items=items,
            counts={k: r[k] for k in ("both_pass", "both_fail", "only_a", "only_b", "undecided_a", "undecided_b")},
            agree_share=r["agree_share"]), aid)

    def write_findings(self, sc_id: str, findings: list[values.Finding], batch: str = "") -> list[str]:
        """Every Finding of one Scorecard, as one batch named by the Scorecard
        (or `batch`: a check's flips, which name the Scorecards of two tries)."""
        self.put("finding", batch or sc_id, [{
            "finding_id": f.id, "target": self.target, "scorecard_id": f.scorecard_id,
            "measurement_id": f.measurement_id, "instrument": f.instrument, "need": f.need, "cause": f.cause,
            "code": f.code, "owner": f.owner, "items": len(f.items), "qids": ",".join(i["qid"] for i in f.items),
            "items_json": j(f.items), "model_json": j(f.model), "at": f.at, "failure_group": f.failure_group,
            "subject_id": f.subject_id} for f in findings])
        self.put("finding_item", batch or sc_id, [{"finding_id": f.id, "target": self.target, "qid": i["qid"], "seq": n,
                                                   **{c: i.get(c) for c in FLIP_ITEM if f.code == "flip"}}
                                                  for f in findings for n, i in enumerate(f.items, 1)])
        return [f.id for f in findings]

    # ------------------------------------------------------------ lineage
    def children(self, vid: str) -> list[tuple[str, str]]:
        """The values made directly from `vid`: (table, id), in the order the record holds them."""
        out: list[tuple[str, str]] = []
        for table, (own, cols, lists) in PARENT_COLUMNS.items():
            for r in self.rows(table):
                named = [r.get(c) for c in cols] + [x for c in lists if r.get(c) for x in json.loads(r[c])]
                if vid in named and r.get(own) and (table, r[own]) not in out:
                    out.append((table, r[own]))
        return out

    def lineage(self, vid: str) -> list[tuple[str, str]]:
        """Every value made from `vid`, directly or through others: (table, id), each once, nearest first."""
        out: list[tuple[str, str]] = []
        todo = [vid]
        while todo:
            for x in self.children(todo.pop(0)):
                if x not in out:
                    out.append(x)
                    todo.append(x[1])
        return out

    # ------------------------------------------------------------ read
    def workload(self, wid: str, goldens_version: str | None = None) -> values.Workload:
        """The Workload as last pinned, or as pinned with `goldens_version`. A version whose items are not all here
        is passed over (another run may be loading it now): every version of one id has the same items."""
        self.one("workload", "workload", workload_id=wid)
        rows = sorted(self.rows("workload", workload_id=wid), key=lambda x: x.get("at") or "")
        rows = [x for x in rows if goldens_version is None or x.get("goldens_version") == goldens_version]
        if not rows:
            raise SystemExit(f"Refused: workload {wid} was never pinned with keys version {goldens_version}.")
        items = self.rows("workload_item", workload_id=wid)
        for r in reversed(rows):
            got = [x for x in items if (x.get("set_sha") or r["set_sha"]) == r["set_sha"]]
            if len(got) >= (r.get("items") or 0):
                break
        else:
            raise SystemExit(f"Refused: no version of workload {wid} has all of its items "
                             f"({len(got)} of {r['items']} in version {(r['set_sha'] or '')[:12]}).\n"
                             f"Fix: load the rows its writer stored and did not load, then the same command.")
        return values.read_as(values.Workload(
            set_name=r["set_name"], version=r["set_sha"], items=[json.loads(x["item_json"]) for x in got],
            set_dir=r["set_dir"], items_version=r.get("items_version") or "",
            goldens_version=r.get("goldens_version") or "",
            shas=[{"qid": x["qid"], "item_sha": x["item_sha"], "golden_sha": x["golden_sha"]}
                  for x in got if x.get("item_sha")]), wid)

    def subject(self, sid: str) -> values.Subject:
        r = self.one("subject", "subject", subject_id=sid)
        return values.read_as(values.Subject(
            content_hash=r["content_hash"], environment=r["environment"], package=r["package"],
            model_path=r["model_path"], mcp_url=r["mcp_url"], publisher=r["publisher"],
            search_mode=r["search_mode"], gate=r["gate"], version_id=r["version_id"] or None,
            model_repo=r.get("model_repo") or "", model_commit=r.get("model_commit") or "",
            model_diff=r.get("model_diff") or "", model_diff_sha=r.get("model_diff_sha") or "",
            model_untracked=json.loads(r["model_untracked_json"]) if r.get("model_untracked_json") else []), sid)

    def measurement_row(self, mid: str) -> dict[str, Any]:
        """The `measurement` row of a Measurement id."""
        got = self.rows("measurement", measurement_id=mid)
        return got[-1] if got else self.one("measurement", "measurement", measurement_id=mid)

    def run_scorecard_row(self, run_id: str) -> dict[str, Any] | None:
        """The `scorecard` row of the Scorecard the workflow made of the run it named `run_id`: the first
        of its Measurement's (one box.py made later is its own). None when the record holds no
        Measurement by that name. The row names the Scorecard, its Workload and its Subject, and no
        verdict is read for it."""
        m = self.rows("measurement", run_id=run_id)
        mid = m[-1].get("measurement_id") if m else None
        return measure_rules.run_scorecard(run_id, mid, self.rows("scorecard", measurement_id=mid) if mid else [])

    def search_check_stands(self, run_id: str) -> bool:
        """Did R take this search check, read from its rows: not when a call of it errored, the server changed release
        during it, or too many tries were served unpicked. R measure --search stores such a check and refuses it, so
        a resume must not make it the loop's base. It reads only what a resume on another machine fetches
        (record_schema.RESUME_TABLES): the error of a failed call is on its question's verdict."""
        m = self.rows("measurement", run_id=run_id)
        if not m or compare_rules.two_releases(m[-1].get("server_release")):
            return False
        sc = self.run_scorecard_row(run_id) or {}
        if any(json.loads(v.get("detail_json") or "{}").get("error")
               for v in (self.rows("verdict", scorecard_id=sc["scorecard_id"]) if sc else [])):
            return False
        t = json.loads(sc.get("totals_json") or "{}")
        n, tries = t.get("unpicked_tries"), t.get("try_count")
        return not (isinstance(n, int) and isinstance(tries, int) and measure_rules.too_unpicked(n, tries))

    def run_scorecard(self, run_id: str) -> values.Scorecard | None:
        """The Scorecard of `run_scorecard_row`, with its verdicts. None when the record holds none."""
        r = self.run_scorecard_row(run_id)
        return self.scorecard(r["scorecard_id"]) if r else None

    def measurement(self, mid: str) -> values.Measurement:
        r = self.measurement_row(mid)
        # Whose searches a search check sent (measure_search's searches_from) is not a column: it is
        # read back from the Workload item it was copied from.
        whose = {}
        if r["instrument"] == "search" and r.get("workload_id"):
            whose = {it["qid"]: it["searchesFrom"] for x in self.rows("workload_item", workload_id=r["workload_id"])
                     for it in [json.loads(x["item_json"])] if it.get("searchesFrom")}
        items = [{"qid": x["qid"], "request": json.loads(x["request_json"]), "event": json.loads(x["event_json"]),
                  "latency_s": x["latency_s"], "error": x["error"] or None,
                  **({"searches_from": whose[x["qid"]]} if x["qid"] in whose and x["request_json"] != "null"
                     else {})}
                 for x in self.rows("measurement_item", run_id=r["run_id"])]
        # Read by its id, it keeps it: R's row holds the run's own status and end time over the value's.
        return values.read_as(values.Measurement(
            instrument=r["instrument"], workload_id=r["workload_id"],
            subject_id=r["subject_id"], search_mode=r["retrieval_mode"],
            started_at=r["started_at"], ended_at=r["ended_at"],
            finished=r["status"] == "complete", items=items,
            settings=json.loads(r["settings_json"]) if r.get("settings_json") else {},
            finishes=r.get("finishes") or ""), r.get("measurement_id") or "")

    def scorecard(self, sid: str) -> values.Scorecard:
        r = self.one("scorecard", "scorecard", scorecard_id=sid)
        inst = instruments.get(r["instrument"])
        items = [{"qid": v["qid"], "status": v["status"], "score": v["score"],
                  **inst.detail_in(json.loads(v["detail_json"])),
                  **({"item_sha": v["item_sha"], "golden_sha": v["golden_sha"]} if v.get("item_sha") else {})}
                 for v in self.rows("verdict", scorecard_id=sid)]
        if len(items) != int(r.get("items") or 0):
            # A fetch may have stopped part way. Read as a Scorecard of the items here, it would say that nothing
            # else failed.
            raise NoVerdicts(f"scorecard {sid}", int(r.get("items") or 0), len(items), [self.out, *self.also])
        # Read by its id, it keeps it (values.read_as): a converted record's fields are today's, and its
        # verdicts, findings and comparisons name the id it was stored under.
        return values.read_as(values.Scorecard(
            instrument=r["instrument"], measurement_id=r["measurement_id"], golden_id=r["golden_id"],
            workload_id=r["workload_id"], workload_version=r["workload_version"], subject_id=r["subject_id"],
            search_mode=r["search_mode"], statuses=json.loads(r["statuses_json"]), items=items,
            totals=json.loads(r["totals_json"]), at=r["at"], candidate_id=r.get("candidate_id") or "",
            scorer_id=r.get("scorer_id") or "", items_version=r.get("items_version") or "",
            goldens_version=r.get("goldens_version") or "", routes_id=r.get("routes_id") or ""), sid)

    def candidate(self, cid: str) -> values.Candidate:
        r = self.one("candidate", "candidate", candidate_id=cid)
        e = self.one("model_edit", "candidate diff", edit_id=cid)
        aims = [x["qid"] for x in self.rows("candidate_target", candidate_id=cid)]
        return values.read_as(values.Candidate(
            base_subject_id=r["base_subject_id"], diff=e["diff"], aims=aims, title=r["title"],
            tables=json.loads(r["tables_json"]) if r.get("tables_json") else [],
            edit_kind=r.get("edit_kind") or "", attested_source=r.get("attested_source") or "",
            unattested_why=(r.get("why") or "") if propose_rules.unattested(
                r.get("edit_kind"), r.get("attested_source")) else ""), cid)

    def comparison(self, cid: str) -> values.Comparison:
        r = self.one("comparison", "comparison", comparison_id=cid)
        items = [{"qid": i["qid"], "base_status": i["base_status"] or None,
                  "candidate_status": i["candidate_status"] or None, "base_score": i["base_score"],
                  "candidate_score": i["candidate_score"], "moved": i["moved"],
                  **({"why": i["why"]} if i.get("why") else {}),
                  **({"move": i["move"]} if i.get("move") else {}),
                  # A pooled comparison's fields (compare.POOLED_FIELDS); a pair has none.
                  **({k: json.loads(i[k]) if k == "tags" else (i[k] if i[k] != "" else None)
                      for k in POOLED_FIELDS} if i.get("base_tries") is not None else {})}
                 for i in self.rows("comparison_item", comparison_id=cid)]
        n = sum(int(r.get(k) or 0) for k in ("gained", "lost", "same", "undecided", "set_aside"))
        if n != len(items):
            raise NoVerdicts(f"comparison {cid}", n, len(items), [self.out, *self.also])
        return values.read_as(values.Comparison(
            instrument=r["instrument"], workload_version=r["workload_version"], search_mode=r["search_mode"],
            base_scorecard_id=r["base_scorecard_id"], candidate_scorecard_id=r["candidate_scorecard_id"],
            base_subject_id=r["base_subject_id"], candidate_subject_id=r["candidate_subject_id"], items=items,
            base_totals=json.loads(r["base_totals_json"]), candidate_totals=json.loads(r["candidate_totals_json"]),
            candidate_id=r.get("candidate_id") or "",
            **{f: json.loads(r[f + "_json"]) for f in ("base_scorecard_ids", "candidate_scorecard_ids")
               if r.get(f + "_json")}), cid)

    def comparison_to_decide(self, cid: str) -> values.Comparison:
        """The Comparison a Decision is made from again. Its id is the hash of what it holds, so one that no
        longer gives its id is not the Comparison that was made, and is refused. The Candidate a workflow stored
        beside it (write_comparison's `bookkeeping`) is not in the hash, so it is also tried without."""
        c = self.comparison(cid)
        if cid not in (dataclasses.replace(c).id, dataclasses.replace(c, candidate_id="").id):
            raise SystemExit(f"Refused: comparison {cid} in {self.out} does not hold what it held when it was made "
                             f"(its contents give another id), so nothing is decided from it.\n"
                             f"Fix: compare its scorecards again (box.py compare --base "
                             f"{' '.join(c.base_scorecard_ids or [c.base_scorecard_id])} --candidate "
                             f"{' '.join(c.candidate_scorecard_ids or [c.candidate_scorecard_id])}), then decide that comparison.")
        return c

    def decision(self, did: str) -> values.Decision:
        r = self.one("decision", "decision", decision_id=did)
        return values.read_as(values.Decision(
            comparison_id=r["comparison_id"], candidate_id=r["candidate_id"], result=r["result"],
            rule=json.loads(r["rule_json"]), aims=json.loads(r["aims_json"]),
            conditions=json.loads(r["conditions_json"]),
            lost=json.loads(r["lost_json"]) if r.get("lost_json") else [], reason=r["detail"], at=r["at"]), did)

    def findings(self, scorecard_id: str) -> list[values.Finding]:
        """The Findings Diagnose stored for a Scorecard, in the order it wrote them. Empty when it has not run."""
        return [self._finding(r) for r in self.rows("finding", scorecard_id=scorecard_id)]

    @staticmethod
    def _finding(r: dict[str, Any]) -> values.Finding:
        """A Finding from its row, under the id the row gives it: a candidate that aims at a finding names
        that id, whatever a converter has since done to the row's fields."""
        return values.read_as(values.Finding(
            instrument=r["instrument"], scorecard_id=r.get("scorecard_id") or "",
            measurement_id=r.get("measurement_id") or "", need=r["need"], cause=r["cause"], code=r["code"],
            owner=r["owner"], items=json.loads(r["items_json"]), model=json.loads(r["model_json"]), at=r["at"],
            failure_group=r.get("failure_group") or "", subject_id=r.get("subject_id") or ""),
            r.get("finding_id") or "")

    def model_findings(self, subject_id: str) -> list[values.Finding]:
        """The model reader's Findings for one model version (DI2), in the order it wrote them."""
        return [self._finding(r) for r in self.rows("finding", subject_id=subject_id) if not r.get("scorecard_id")]
