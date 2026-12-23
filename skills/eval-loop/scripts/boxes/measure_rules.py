"""Measure's rules, in one place. Stdlib only.

Measure runs the workload against a subject with one instrument and records
what happened (reference/boxes.md). These are the rules it owns, so every
runner and every reader asks here instead of keeping a copy:

- the answerer's limits (turns, time, how many at once, earlier questions of
  a follow-up, the cost cap);
- how a query is timed (how many repeats, the typical time);
- when one item's result is void, and which kind of void it is;
- whether a measurement finished (`run_status`);
- what a query that ran reads: its source, view, join paths and fields, from
  the served model's own report of it (`query_shape`, `query_fields`). Golden
  reads a route's needs with it, and the latency replay a query's shape;
- each query that was run, as one record (`query_record`): the one reader of
  a query response's path report and of a logged access record alike. The
  answer run's Measure and Collect's log reader both call it;
- the figure an answer leads with (`lead_figure`), and which of the queries
  it ran the answer rests on (`rests_on`). Measure is the first box that
  holds both the answer's prose and each query's own result, so the rule
  lives here: Score reads it to tell the judge which rows are the answer's,
  and Diagnose to tell whether two tries gave the same answer.

It never reads a golden and never says right or wrong.
"""
from __future__ import annotations

import datetime
import math
import re

from typing import Any, Iterable, Sequence

# ---------------------------------------------------------------- the answerer's limits

# Turns one answer may take. Chosen by judgement, not measured. The one arm
# that recorded it: completed answers took a median of 17 turns, and four of
# 29 hit 30 (run_baseline.py, the run.json pins).
MAX_TURNS = 30
# Seconds one answer may run before it is stopped. Chosen by judgement, not
# measured: about two minutes a turn at the turn cap's median, with room.
ANSWER_TIMEOUT_S = 900
# Answers run at once. Chosen by judgement, not measured: a laptop Publisher
# and one account's rate limit both stayed responsive at four.
PARALLEL = 4
# Earlier questions of a follow-up put to the same answerer before it.
# Chosen by judgement, not measured: enough to give the answerer the context a
# person had, few enough that one item does not cost four answers.
MAX_PRIOR = 3
# How far a second attempt raises the turn cap for an answer cut off at it.
# The cap is a harness setting, and the same cap would cut the same answer off
# at the same place; doubling gave every recovered case room in the runs that
# used it. Chosen by judgement, not measured.
RECOVERY_TURN_FACTOR = 2
# Answers in a row that failed, were cut off at the turn cap, or found the
# server dead, before the run stops spending. Chosen by judgement, not
# measured: one or two is bad luck, four is the environment.
ABORT_AFTER_IN_A_ROW = 4

# The cost cap for a run: its questions times the measured cost of one answer,
# times CAP_MARGIN, and never under CAP_FLOOR_USD. DEFAULT_ANSWER_USD is the
# cost of one answer before any run of the set measured it. All three are
# chosen by judgement, not measured; the cap replaced a fixed $15 that an
# 88-question run sat right at.
DEFAULT_ANSWER_USD = 0.25
CAP_MARGIN = 1.5
CAP_FLOOR_USD = 2.0


def cost_cap(questions: int, answer_usd: float) -> float:
    """A run's cost cap in dollars, for `questions` answers at `answer_usd` each."""
    return round(max(CAP_FLOOR_USD, questions * answer_usd * CAP_MARGIN), 2)


# A search item with no search targets sends nothing. It is stored with this
# in its error column and read as skipped, not failed: a measurement is
# finished without it, and Score leaves it undecided.
NO_SEARCH_TARGETS = "no search targets"

# ---------------------------------------------------------------- who picked the fields of a search answer
# A ranked get_context answer is made in two steps. Search ranks the fields (lexical, or `semantic` when an
# embedding provider is configured). Then either the server's chat model picks, for each source, which of
# the fields search found answer each target (`retrieval.llm` configured), or, with no model, the server
# serves each target's top 3 measures and top 5 dimensions (the server's rerank.ts, `unjudged`). The two
# give different answers to the same search, so every search number says which it was, and that is read
# from the ANSWER, never from what was configured:
#   model     the answer names a model (`judge_model`) and its ranking step answered
#   none      no model picked (`judge_model` is "off" or absent): top hits only
#   degraded  a model is configured and a pick call of its did not answer, for the whole answer (the
#             degraded warning) or for a source (a warning names it, or a field is marked as served
#             without the step's check): those fields are top hits, served without a pick
# The model makes one more call, which orders the sources. When only that call did not answer, the fields
# are still the model's picks and the sources come back in search's order: `ranking` is `search` and no
# warning or mark says a pick failed. That answer is `model`, and says its order apart (ordered_by_search).
PICKED = ("model", "none", "degraded")
# The words the server uses for a ranking step that did not answer (rerank.ts DEGRADED_WARNING and
# leftOutWarnings; response.ts uncheckedReason).
_PICK_FAILED = ("final ranking step", "not ranked because this request reached its limit on model calls")
_UNCHECKED = "served without the final ranking step's check"


def picked(payload: Any) -> str:
    """Who picked the fields of one get_context answer: one of PICKED, or "" for an answer that ranked
    nothing (still indexing, an error, a listing)."""
    if not isinstance(payload, dict) or payload.get("retrieval") not in ("lexical", "semantic"):
        return ""
    model = payload.get("judge_model")
    if not isinstance(model, str) or model in ("", "off"):
        # No model named. An answer that returned no source had nothing to pick from, and a server set to
        # pick names no model for it either: it says nothing of who picked (the paid proof run, where two
        # searches scoped to one field came back empty and were read as answers served unpicked).
        return "none" if payload.get("sources") else ""
    warnings = " ".join(str(w) for w in payload.get("warnings") or [])
    unchecked = any(_UNCHECKED in str(t.get("match_reason") or "")
                    for s in payload.get("sources") or [] if isinstance(s, dict)
                    for e in s.get("entities") or [] if isinstance(e, dict)
                    for t in e.get("matched_targets") or [] if isinstance(t, dict))
    if unchecked or any(x in warnings for x in _PICK_FAILED):
        return "degraded"
    return "model"


def ordered_by_search(payload: Any) -> bool:
    """Did a ranked answer's sources come back in search's order, the model's ordering call not having
    answered (`ranking: search`)? Its fields may still be the model's picks (`picked`)."""
    return isinstance(payload, dict) and payload.get("ranking") == "search"


# ---------------------------------------------------------------- the server's own trace of a search
# Asked for with this header, a ranked answer carries what each of the server's steps kept
# (retrieval/search/engine.ts): every candidate of every target in fused rank order with its cosine and
# its keyword score, the sources grouping kept and what each offers, and the fields served. A server that
# sends none (an older one, a hosted one) is read as having none: the check stores no candidates.
TRACE_HEADERS = {"X-Publisher-Retrieval-Trace": "full"}
# Why a candidate was not served.
CUT_WORDS = {
    "top_hits": "with no model picking, the response serves only the top 3 measures and top 5 dimensions of a "
                "target, counted over every kept source, and this field ranked below them",
    "not_picked": "the server's model was shown it on its source and did not pick it",
    "source_not_kept": "grouping did not keep its source: at most 7 sources are kept for a request",
    "not_offered": "its source was kept and did not offer it for this target (it is reached there through a "
                   "join, and served on its own source instead)",
    "left_out": "it was picked for this target, and the response did not hold it",
}


# What one question of the search probe (search_probe.py) should cost, as a share of what one answer
# costs: its agent searches as an answerer does and runs no query. An estimate for the budget until a
# probe is paid for and measured; the probe records what it did cost.
SEARCH_PROBE_ANSWER_SHARE = 0.5


def not_indexed_of(indexed: Any) -> dict[str, str]:
    """{entity id: the sentences of its doc the index does not hold, joined by " | "} from a trace's
    `fcj.indexed`, which a server that reports what it indexed sends: per node, the text indexed and the
    sentences it filed as rules. Only a node with such a sentence has an entry. Read loosely, because no
    released server sends it yet: a list of nodes or a mapping by id, each with `rule_sentences` (or
    `rules`) as strings or as objects with a `sentence` or `text`."""
    nodes = [{"id": k, **v} for k, v in indexed.items() if isinstance(v, dict)] if isinstance(indexed, dict) \
        else [n for n in indexed or [] if isinstance(n, dict)] if isinstance(indexed, list) else []
    out = {}
    for n in nodes:
        nid = n.get("id") or n.get("entity_id") or n.get("node")
        said = [str(x.get("sentence") or x.get("text") or "") if isinstance(x, dict) else str(x)
                for x in (n.get("rule_sentences") or n.get("rules") or [])]
        said = [x.strip() for x in said if x and x.strip()]
        if nid and said:
            out[str(nid)] = " | ".join(said)
    return out


def trace_of(payload: Any, in_response: Iterable[str]) -> dict[str, Any] | None:
    """One answer's trace as the record keeps it, or None when the answer carries none. `in_response` is
    the entity ids the answer's cards hold: a candidate is `served` when the response holds it, never because
    it was picked. The trace says how the fields
    were picked (`picking`: judged by the model, unjudged, or degraded), the sources grouping kept, the
    model calls and tokens the answer cost, and per target its candidates in fused rank order, each
    {"rank", "id", "cosine", "facet" (the embedding row that gave the cosine), "cosine_rank", "bm25",
    "keyword_rank", "kept" (its own source was kept and offers it), "served" (the response holds it, for this
    target or another), "for_target" (the response holds it because of THIS target: it was picked for it, by
    the model or as a top hit, and no cut of the last step took it), "picked_by_model" (for this target; None
    with no model), "cut_by" (CUT_WORDS, "" when served)}."""
    full = payload.get("retrieval_trace_full") if isinstance(payload, dict) else None
    f = full.get("fcj") if isinstance(full, dict) else None
    if not isinstance(f, dict) or not isinstance(f.get("search"), list):
        return None
    kept = [k.get("source") for k in (f.get("group") or {}).get("kept") or []]
    rerank = f.get("rerank") or {}
    picking = str(rerank.get("mode") or "")
    judged = picking == "judged"
    held = set(in_response)
    targets = []
    for t in f["search"]:
        i = t.get("target_index")
        own = {c.get("id") for c in t.get("candidates") or []}
        offered = {o.get("id") for k in (f.get("group") or {}).get("kept") or [] for o in (k.get("offers") or {}).get(str(i)) or []
                   if o.get("id") in own and str(o.get("id")).split(":")[1:2] == [k.get("source")]}
        picked = {x for s in rerank.get("sources") or [] for p in s.get("picks") or [] if p.get("target_index") == i
                  for x in p.get("ids") or []}
        rows = []
        for c in t.get("candidates") or []:
            cid = c.get("id")
            src = str(cid).split(":")[1] if str(cid).count(":") >= 2 else ""
            cut = "" if cid in held else "left_out" if cid in picked \
                else "source_not_kept" if src not in kept else "not_offered" if cid not in offered \
                else "not_picked" if judged else "top_hits"
            ranks = c.get("ranks") or {}
            rows.append({"rank": c.get("rank"), "id": cid, "cosine": c.get("cosine"), "facet": c.get("facet"),
                         "cosine_rank": ranks.get("close"), "bm25": c.get("bm25"), "keyword_rank": ranks.get("keyword"),
                         "kept": cid in offered, "served": cid in held,
                         "for_target": cid in held and cid in picked,
                         "picked_by_model": (cid in picked) if judged else None, "cut_by": cut})
        lists = t.get("lists") or {}
        targets.append({"index": i, "type": t.get("target_type"), "text": t.get("text"),
                        "on_cosine_list": lists.get("close"), "on_keyword_list": lists.get("keyword"), "candidates": rows})
    stages = ((payload.get("retrieval_trace") or {}).get("stages") or []) if isinstance(payload.get("retrieval_trace"), dict) else []
    return {"picking": picking, "kept_sources": kept, "targets": targets,
            # What the server says its index does not hold, only from a server that reports what it indexed:
            # Diagnose then reads the server's word, not the skill's copy of its word list.
            **({"not_indexed": not_indexed_of(f["indexed"])} if "indexed" in f else {}),
            "model_calls": sum(s.get("llm_calls") or 0 for s in stages),
            "tokens_in": sum((s.get("tokens") or {}).get("input") or 0 for s in stages),
            "tokens_out": sum((s.get("tokens") or {}).get("output") or 0 for s in stages)}


# A search mode as a Subject, a Measurement and a Scorecard carry it: how the searches were ranked, then
# "+model" when the server is set to have its model pick the fields. Compare refuses two Scorecards of
# different modes, so a check measured with the model picking is never compared with one measured without.
# It is what the server was set to and answered with in general. An answer the picking step did not answer
# for does not change it: that is ONE try measured another way (`unpicked`), never a run measured another
# way. "+model-in-part" is the label a run got for such a try before; no measurement is given it now.
MODEL_PICKED, MODEL_IN_PART = "+model", "+model-in-part"


def search_mode_said(answers: Iterable[tuple[str, str]]) -> str:
    """The search mode of a check from what its ranked answers said: each (how it was ranked, who picked).
    "" with no ranked answer. MODEL_PICKED when any answer names a model, picked or not (`model`,
    `degraded`): the server is set to pick."""
    said = [(r, p) for r, p in answers if r]
    if not said:
        return ""
    ranked = {r for r, _ in said}
    picks = {p or "none" for _, p in said}
    how = ranked.pop() if len(ranked) == 1 else "mixed"
    return how + (MODEL_PICKED if picks & {"model", "degraded"} else "")


# ---------------------------------------------------------------- a try the picking step did not answer for
# More than this share of a measurement's tries served unpicked, and it is no measurement under its mode: it
# is refused before anything is compared. 5%: the worst real runs had 3 of 88 tries (3.4%) and 4 of 176
# (2.3%), which must stand, and at 5% the questions set aside stay under about one in ten of a check of two
# runs, so the comparison still reads nine questions in ten. Chosen by judgement from those four counts.
UNPICKED_SHARE_LIMIT = 0.05
# One or two such tries never refuse a measurement, however few tries it has: a flaky call is not a mode.
UNPICKED_ALWAYS_ALLOWED = 2


def unpicked(mode: str | None, picked_by: str | None) -> bool:
    """Was a try's answer served without the model's pick, in a measurement whose server is set to pick
    (`mode`): its answers say the picking step did not answer (`degraded`, or they differ), or name no model
    (`none`). Under a mode with no model, top hits are how every try was measured: never unpicked."""
    return picker_of(mode) != "none" and picked_by in ("degraded", "none")


def call_picked(event: dict[str, Any]) -> str:
    """Who picked the fields of one stored get_context call (`picked`, one of PICKED, or ""): what the call
    kept (its `picked`), else, for a call stored before that was kept, the model its answer named. A call
    that names no model and returned nothing had nothing to pick from: "" (see `picked`), which a call
    stored as `none` before that rule is read by too."""
    summary = event.get("rankedSummary")
    said = event.get("picked") or ("" if summary is None or "judge_model" not in event else
                                   "none" if event.get("judge_model") in (None, "", "off") else "model")
    if said == "none" and isinstance(summary, dict) and not summary.get("entityIds") and not summary.get("resultCount"):
        return ""
    return said


def run_picks(attempts: Iterable[dict[str, Any]]) -> bool:
    """Is the server of these answers set to have its model pick the fields: does any call say a model
    picked, or was due to (`degraded`)?"""
    return any(call_picked(c) in ("model", "degraded") for a in attempts
               for c in a.get("calls") or [] if c.get("tool") == "get_context")


def attempt_unpicked(attempt: dict[str, Any], run_picks: bool = False) -> bool:
    """Was one answer's search served unpicked: a get_context call of its says the picking step did not
    answer (`degraded`), or returned fields and names no model (`none`) though a model picked for another
    call of the attempt, or of the run (`run_picks`). What the run's recovery pass reads to answer it once
    more (measure_answer.recover_voided). Score marks the same tries from the Measurement's mode (unpicked)."""
    picks = {call_picked(c) for c in attempt.get("calls") or [] if c.get("tool") == "get_context"} - {""}
    return "degraded" in picks or ("none" in picks and (run_picks or "model" in picks))


def too_unpicked(n: int, tries: int) -> bool:
    """Were too many of a measurement's tries served unpicked for it to be a measurement under its mode?"""
    return n > max(UNPICKED_SHARE_LIMIT * tries, UNPICKED_ALWAYS_ALLOWED)


def pinned_mode(ranking: str | None, payload: Any) -> str:
    """The search mode Pin gives a Subject: how the server ranks (`ranking`, lexical with none), with
    MODEL_PICKED when its answer names a model to pick the fields (`judge_model`). It is what the server is
    set to do, read off its answer. What a measurement's own answers got is search_mode_said: a picking
    step that did not answer for one probe does not change the pin."""
    model = payload.get("judge_model") if isinstance(payload, dict) else None
    return (ranking or "lexical") + (MODEL_PICKED if isinstance(model, str) and model not in ("", "off") else "")


def ranking_of(mode: str | None) -> str:
    """How the searches of a search mode were ranked: lexical, semantic or mixed."""
    return str(mode or "").split("+", 1)[0]


def picker_of(mode: str | None) -> str:
    """Who picked the fields under a search mode (PICKED)."""
    m = str(mode or "")
    return "degraded" if m.endswith(MODEL_IN_PART) else "model" if m.endswith(MODEL_PICKED) else "none"


# ---------------------------------------------------------------- what a search check costs
# No answer run is paid for a search check. Where the server's model picks the fields it costs the model
# calls the server makes for each search, and each answer says how many (`retrieval_trace`).
def model_use(payload: Any) -> dict[str, Any] | None:
    """The model calls and tokens one get_context answer reports: {"model_calls", "tokens_in", "tokens_out"},
    or None when it reports none (an older server, a listing). Never read as zero then."""
    trace = payload.get("retrieval_trace") if isinstance(payload, dict) else None
    stages = trace.get("stages") if isinstance(trace, dict) else None
    if not isinstance(stages, list):
        return None
    tokens = [s.get("tokens") for s in stages if isinstance(s.get("tokens"), dict)]
    return {"model_calls": sum(s.get("llm_calls") or 0 for s in stages),
            "tokens_in": sum(t.get("input") or 0 for t in tokens) if tokens else None,
            "tokens_out": sum(t.get("output") or 0 for t in tokens) if tokens else None}


def model_use_total(events: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """A check's model calls and tokens: the sum over the calls that reported theirs (`model_use_reported`
    of them). Every count is None when no call reported: not known, never zero."""
    said = [e["model_use"] for e in events if isinstance(e.get("model_use"), dict)]
    def total(k: str) -> int | None:
        got = [u[k] for u in said if u.get(k) is not None]
        return sum(got) if got else None
    return {"model_calls": total("model_calls"), "model_tokens_in": total("tokens_in"),
            "model_tokens_out": total("tokens_out"), "model_use_reported": len(said)}


def cost_line(totals: dict[str, Any]) -> str:
    """What a search check cost, in a sentence, from its Scorecard's totals. No dollars: the server reports
    calls and tokens, not a price."""
    calls = totals.get("model_calls")
    if calls is None:
        return ("no answer run was paid for this check; its answers did not say how many model calls the "
                "server made")
    if not calls:
        return "no answer run was paid for this check, and the server made no model call for it"
    tokens = (f" ({totals['model_tokens_in']:,} tokens in, {totals.get('model_tokens_out') or 0:,} out)"
              if totals.get("model_tokens_in") is not None else "")
    return (f"no answer run was paid for this check; the server's model made {calls:,} call{'s' if calls != 1 else ''} "
            f"for it{tokens}")


# How a search was ranked, in a word a person reads in a line R or serve.py prints.
RANKED_WORDS = {"lexical": "keywords", "semantic": "embeddings"}
_PICKER_WORDS = {"model": "fields picked by the server's model", "none": "top hits only",
                 "degraded": "fields picked by the server's model for some answers and not others"}


def mode_words(mode: str | None) -> str:
    """A search mode with what it means: "semantic+model (ranked by embeddings, fields picked by the
    server's model)"."""
    ranked = RANKED_WORDS.get(ranking_of(mode), ranking_of(mode) or "nothing recorded")
    return f"{mode or 'not recorded'} (ranked by {ranked}, {_PICKER_WORDS[picker_of(mode)]})"


def skipped(item: dict) -> bool:
    """An item Measure had nothing to send for (NO_SEARCH_TARGETS)."""
    return item.get("error") == NO_SEARCH_TARGETS


def calls_cap(calls: int) -> float:
    """The default cost cap for paid work that is not an answer run: a judge
    check's judgements, a diagnosis's agents. Each call is priced as one answer
    before any run measured it (DEFAULT_ANSWER_USD), with cost_cap's margin and
    floor. A judge call or a diagnosing agent has cost less than that so far."""
    return paid_calls(calls)[1]


def paid_calls(calls: int, per_call_usd: float | None = None) -> tuple[float, float]:
    """(expected dollars, cost cap) for `calls` paid calls that are not an
    answer run (a judge check's judgements, a diagnosis's agents), each priced
    at `per_call_usd`: what a run measured one like it cost, else
    DEFAULT_ANSWER_USD. The cap is cost_cap's, so it has its margin and floor.
    The command prints both before it spends."""
    per = per_call_usd if per_call_usd and per_call_usd > 0 else DEFAULT_ANSWER_USD
    return round(calls * per, 2), cost_cap(calls, per)


# A diagnosis (eval-diagnose) is one agent per failed question and one
# grouping agent. Each reads far more than an answer does, so each is priced
# at DIAGNOSE_CALL_ANSWERS answers of the run (diagnose_cost). Measured, paid
# run 4: an answer cost $0.107; the three diagnoses $0.19 to $0.23 and the
# grouping agent $0.25. Priced at one answer each, the estimate said $0.43
# for $0.90.
DIAGNOSE_CALL_ANSWERS = 2.0


def diagnose_cost(questions: int, per_answer_usd: float | None = None) -> tuple[float, float]:
    """(expected dollars, cost cap) of diagnosing `questions` failed questions:
    paid_calls for one agent each and the grouping agent, each at
    DIAGNOSE_CALL_ANSWERS times what one answer of the run cost (else
    DEFAULT_ANSWER_USD)."""
    per = per_answer_usd if per_answer_usd and per_answer_usd > 0 else DEFAULT_ANSWER_USD
    return paid_calls(questions + 1, per * DIAGNOSE_CALL_ANSWERS)


# The judge check before the first paid candidate (R judge-check): by
# default a sample of the base's answers that costs about JUDGE_CHECK_USD,
# each judged JUDGE_CHECK_REPEAT times, the fewest that can disagree. Chosen
# by judgement: paid run 3 judged 15 answers twice for $2.69, and found no
# answer split.
JUDGE_CHECK_USD = 1.0
JUDGE_CHECK_REPEAT = 2


def judge_check_sample(per_judgement_usd: float | None, repeat: int, answers: int) -> int:
    """How many of `answers` the default judge check judges again: as many as
    JUDGE_CHECK_USD buys at `per_judgement_usd` (DEFAULT_ANSWER_USD when no
    run measured it), `repeat` judgements each; at least one."""
    per = per_judgement_usd if per_judgement_usd and per_judgement_usd > 0 else DEFAULT_ANSWER_USD
    return max(1, min(answers, int(round(JUDGE_CHECK_USD / (per * max(repeat, 1)), 9))))


def over_cap(expected: float, cap: float, units: int, unit: str,
             sample_flag: str = "--sample") -> tuple[str, list[str]] | None:
    """Why paid work that is not an answer run must not start, and the flags
    that fix it: its estimate (`expected` dollars for `units` items) passes
    its cost cap, so it would stop part way, store nothing and still be paid
    for. The fixes are a sample of items that fits the cap, or a cap that
    fits the estimate. None when it fits."""
    if units <= 0 or expected <= cap:
        return None
    fits = int(cap // (expected / units))
    return (f"expects about ${expected:.2f} for {units} {unit}(s), past its cost cap ${cap:g}, so it would stop "
            f"part way and store nothing",
            ([f"{sample_flag} {fits}"] if fits else []) + [f"--max-cost-usd {math.ceil(expected * CAP_MARGIN):g}"])


# Seconds one get_context call of a search check may take. Chosen by
# judgement, not measured: a cold semantic search on a laptop answers in a few
# seconds, and two minutes leaves room for an index still loading.
SEARCH_TIMEOUT_S = 120
# Seconds one query of a latency replay may take. Chosen by judgement, not
# measured: long enough for a cold warehouse scan the workload really runs.
QUERY_TIMEOUT_S = 300
# Rows of a replayed query kept to compare answers with. Chosen by judgement,
# not measured: a dashboard tile rarely shows more, and the hash covers all.
ROWS_KEPT = 500

# ---------------------------------------------------------------- timing


def repeats(cfg: Any = None) -> int:
    """Timed calls per query after one warm-up: `[performance] repeats` from
    the set's eval.toml, else its built-in (config.BUILTIN). The one place a
    runner or the recorder reads it, so none of them keeps its own number."""
    import config  # noqa: E402 (eval-answer/scripts, on the path through boxes/__init__)
    value = cfg.get("performance", "repeats") if cfg is not None else None
    return int(value or config.BUILTIN[("performance", "repeats")])


# The version of the rule below (a replay's p50 and p95, each query counted as often as it runs), to be
# stored beside each fact it makes.
PERCENTILE_VERSION = 1


def weighted_percentile(pairs: list[tuple[float, int]], p: float) -> float | None:
    """The p-th percentile (0..1) of values each counted as often as its
    weight (a query's time and how often it ran): the smallest value whose
    running weight reaches p of the total. None for no weight."""
    xs = sorted(pairs)
    total = sum(c for _, c in xs)
    if not total:
        return None
    seen = 0
    for v, c in xs:
        seen += c
        if seen >= p * total:
            return v
    return xs[-1][0]


def typical_ms(rows: Iterable[dict[str, Any]], p: float = 0.5) -> float | None:
    """The typical time of a replay: the p-th percentile (the median by default)
    of each timed query's `median_ms`, each counted as often as it ran
    (`count`, 1 when the workload does not say). The figure the history app
    shows, so the console and the app print one number for one replay."""
    pairs = [(r["median_ms"], r.get("count") or 1) for r in rows
             if not r.get("error") and r.get("median_ms") is not None]
    v = weighted_percentile(pairs, p)
    return None if v is None else round(v, 1)


def share_over(rows: Iterable[dict[str, Any]], ms: float) -> float | None:
    """The share of a replay's runs whose query's median is over `ms` (the
    goal's `slow_query_ms`, 1 s), each query counted as often as it ran, as
    typical_ms counts them. None with no timed query."""
    pairs = [(r["median_ms"], r.get("count") or 1) for r in rows
             if not r.get("error") and r.get("median_ms") is not None]
    total = sum(c for _, c in pairs)
    return round(sum(c for v, c in pairs if v > ms) / total, 3) if total else None


# ---------------------------------------------------------------- void items

# The three ways one answer's result can carry no verdict for a reason that is
# not about the model: cut off at the turn cap, may have read the golden, or the
# environment failed under it.
VOID_KINDS = ("truncated", "contaminated", "failed")

# The answerer CLI's error for an answer cut off at the turn cap.
TURN_CAP_ERROR = "error_max_turns"

# The score `reason` each kind is recorded under, and back again. A failed
# answer's reason carries the error after a colon.
VOID_REASON = {"truncated": "answerer_truncated", "contaminated": "contaminated",
               "failed": "environment_failure"}

# A breach that says the server was not there, not that the answerer reached
# past its fence: "mcp server 'publisher' failed" (measure_answer.isolation_breaches)
# and "server unreachable before the attempt" (measure_answer.run_answerer).
_ENVIRONMENT_BREACH = ("mcp server ", "server unreachable")


def environment_breach(breach: str) -> bool:
    """Is this breach the environment failing rather than a way to the golden?"""
    text = breach.split(": ", 1)[1] if breach.startswith("earlier turn ") else breach
    return text.startswith(_ENVIRONMENT_BREACH)


def void_kind(attempt: dict[str, Any]) -> str | None:
    """Why this answer can carry no verdict, or None when it can.

    The error first, then the breaches, so a dead server is never called
    contaminated: an answer whose server died has a breach that says so, and
    it is the environment that failed, not a fence. A breach that only says the
    server was not there is `failed` for the same reason. An answer that
    finished and was judged, however wrong, is never void.
    """
    if attempt.get("error") == TURN_CAP_ERROR:
        return "truncated"
    if attempt.get("error"):
        return "failed"
    breaches = attempt.get("breaches") or []
    if any(not environment_breach(b) for b in breaches):
        return "contaminated"
    if breaches:
        return "failed"
    return None


def void_kind_of_score(reason: str | None) -> str | None:
    """The void kind of a recorded score, from its `reason`, or None."""
    why = str(reason or "")
    for kind, word in VOID_REASON.items():
        if why == word or why.startswith(word + ":"):
            return kind
    return None


def voided_in_run(meta: dict[str, Any]) -> dict[str, str]:
    """{qid: kind} for every void item a run.json names (its `truncated`,
    `contaminated` and `failed` lists). A run written before `failed` was
    recorded names none failed."""
    return {q: kind for kind in VOID_KINDS for q in meta.get(kind) or []}


# ---------------------------------------------------------------- an answer that was never written

# An answerer sometimes ends its turn on a promise ("Everything checks out. I'll write the answer now.") and
# writes nothing. That is the agent stopping, not what the model led it to say: the case is answered once
# more (measure_answer.recovery_reason), and one that stops again counts as not right, under its own tag
# (score_rules.WRONG_TAGS), beside the model's failures and never among them.
UNFINISHED = "unfinished"

_LEAD_IN = r"^(?:(?:ok(?:ay)?|good|great|perfect|now|next|so|and|then|alright)\b[,.]?\s+)*"
_SOON = (r"(?:let me|let's|i'll|i will|i'm going to|i am going to|i can now|time to)\b"
         r"(?:\s+(?:now|just|then|also))*\s+")
_THE_ANSWER = (r"(?:\s+\w+){0,4}?\s+(?:answer|summary|report|response|reply|write-?up|results|findings|up)"
               r"(?:\s+(?:now|below|for|to|in|with|from|using|and)\b.*)?$")
# The answer itself as what comes next: "write up the final answer", never "report that North leads".
PROMISES_ANSWER = re.compile(
    _LEAD_IN + "(?:" + _SOON + r"(?:write|compose|draft|prepare|put|compile|finali[sz]e|present|give|deliver|provide)"
    + _THE_ANSWER + "|" + _SOON + r"(?:summari[sz]e(?:\s+\w+){0,3}|answer(?:\s+(?:the|this|your)(?:\s+question)?)?)"
    r"(?:\s+now)?$|(?:writing|composing|drafting|preparing|putting|compiling|finali[sz]ing)" + _THE_ANSWER + ")", re.I)
PROMISES_LOOK = re.compile(
    _LEAD_IN + _SOON + r"(?:query|run|check|verify|confirm|pull|fetch|look|search|get|build|compute|calculate)\b", re.I)
# What may stand before the promise and still be no answer: that the work is done, and nothing of its result.
READY = re.compile(r"^(?:ok(?:ay)?|good|great|perfect|done|alright|"
                   r"i (?:now )?have (?:everything|all|enough|what i need|the (?:data|numbers|figures|results))\b[^,:;\d]*|"
                   r"(?:all |both )?(?:of )?(?:the |my )?(?:numbers|figures|queries|checks|results|data|rows|totals|"
                   r"everything|it all)\b[^,:;\d]*\b(?:agrees?|match(?:es)?|checks? out|verified|confirmed|"
                   r"in hand|ready|consistent|lines? up|reconciles?|adds? up))$", re.I)
# A sentence that asks, refuses or sets a condition is an answer of its own kind, however it starts.
ASKS_OR_REFUSES = re.compile(r"\?|n't\b|\bnot\b|\bno\b|\bcannot\b|\bunable\b|\bunless\b|\bif\b|\bonce you\b|"
                             r"\bwhen you\b|\blet me know\b", re.I)


def unfinished(blocks: Sequence[str]) -> bool:
    """Did an answerer stop before it answered? `blocks` is every text it wrote, in order.

    Only when all of it is nothing but promises: each sentence says the work is ready or that something
    comes next, and the last says what. A sentence of any other kind, in any block, may be a result, a
    refusal or a question back to the person, so the judge reads it: a full answer followed by "I'll write
    the answer now." was answered."""
    text = re.sub(r"[*_`#>]+", "", "\n".join(blocks)).replace("\u2019", "'").strip()
    said = [s.strip(" .!:") for s in re.split(r"(?<=[.!:])\s+|\n+", text) if s.strip(" .!:")]
    if not said or any(ASKS_OR_REFUSES.search(s) for s in said):
        return False
    kinds = ["next" if PROMISES_ANSWER.search(s) or PROMISES_LOOK.search(s)
             else "ready" if READY.search(s) else "" for s in said]
    return all(kinds) and kinds[-1] == "next" and lead_figure(text) is None


# ---------------------------------------------------------------- did it finish

# More than this share of a measurement's items void, and it measured the
# harness, not the subject: its number is withheld and the run is incomplete.
# The same line for the answer run, the search check and the latency replay.
# Half, because past it the void items outnumber the measured ones, so whatever
# is left is a smaller sample than what was lost. Chosen by judgement, not
# measured.
VOID_SHARE_LIMIT = 0.5

# What a run's `status` can be. `aborted`: the runner stopped before it tried
# every item (four in a row failed, the cost cap, a refused sign-in).
# `incomplete`: every item was tried and the result still cannot be used (the
# package version moved during it; too many items void; a void answer not yet
# given its second attempt). `complete`: otherwise.
STATUSES = ("complete", "incomplete", "aborted")


def too_void(void: int, items: int) -> bool:
    """Are more than VOID_SHARE_LIMIT of a measurement's items void?"""
    return items > 0 and void > VOID_SHARE_LIMIT * items


def run_status(*, stopped: bool, moved: Any, items: int, void: int,
               unretried: int = 0) -> str:
    """`complete`, `incomplete` or `aborted` (STATUSES), for every runner.

    `stopped`: the runner gave up before trying every item. `moved`: the
    package version changed during the run. `items`: how many were tried.
    `void`: how many of those have no usable result (an answer run counts the
    answers the judge could not judge here too). `unretried`: void answers that
    have not had their second attempt (only an answer run retries).

    There is no minimum item count on purpose: a one-question rerun whose one
    answer failed has nothing to report, and calling it complete would pass a
    0 of 0 to whoever reads it.
    """
    if stopped:
        return "aborted"
    if moved or unretried or too_void(void, items):
        return "incomplete"
    return "complete"


# ---------------------------------------------------------------- what a query reads
# The served model reports, with each query's result, what the query reads:
# its `path.query`, which the compiler fills in (`sourceName`, `viewName`,
# `groupedBy`, `filteredBy`, `measures`). A field defined inside the query is
# reported as the model fields it reads, and a field read through a join by
# its dotted path. This is the one reader of it.

# What a stored get_context call keeps of each source card (`rankedSummary.cards`): the source, its package,
# its model file, and the names of the joins the card lists (`source_info.joins`). The join names are what
# Score reads to say a field on a joined source's own card was within reach (score_rules.found_on).
CARD_FIELDS = ("source", "package", "model_path", "joins")


def cards_of(payload: Any) -> list[list[Any]]:
    """Each source card of a response as [source, package, model path, [join names]] (CARD_FIELDS), in
    order. Kept because the entity ids are deduplicated: the same source returned on two cards shows only
    here. And because a card's join list is in no entity id."""
    out = []
    for node in (payload.get("sources") if isinstance(payload, dict) else None) or []:
        info = (node.get("source_info") or {}) if isinstance(node, dict) else {}
        rid = info.get("resource_id") or {}
        if rid.get("source"):
            joins = [j["name"] for j in info.get("joins") or [] if isinstance(j, dict) and j.get("name")]
            out.append([rid["source"], rid.get("package"), rid.get("model_path"), joins])
    return out


# The most stored values a call keeps per field. The server sends at most ten per target, so a field reaches
# this only when many targets found it. A value cut by it is counted (`values_cut`), never dropped in silence.
MAX_VALUES_KEPT = 50
# The most characters kept of one stored value or example. Score compares values cut the same way.
MAX_VALUE_CHARS = 200
# The server says in a response's `warnings`, and nowhere else, that it did not check a field's values
# (retrieval/search/format.ts). `{field}` is `source.field` as the card names it.
_VALUES_NOT_CHECKED = ("{field} was picked for ", "The values of {field} were not searched")


def values_of(payload: Any) -> dict[str, Any]:
    """The stored values a response carried, and nothing else of the data: {"values": {entity id: [[stored
    value, the example or search text it matched], ...]}} for each field that came with any, in the order
    sent. `values` is always there, so an empty one says the response carried none, and a call stored
    without the key was stored before values were kept. Beside it, only when there is something to say:
    `values_cut`, how many MAX_VALUES_KEPT left out; `values_clipped`, the fields with a stored value longer
    than MAX_VALUE_CHARS, kept by its start alone; `values_not_checked`, the fields a warning says were
    returned with their values not checked. That last is a note read off the server's words: no rule decides
    by it."""
    kept: dict[str, list[list[str]]] = {}
    unchecked: list[str] = []
    clipped: list[str] = []
    cut = 0
    warned = [str(w) for w in (payload.get("warnings") if isinstance(payload, dict) else None) or []]
    for node in (payload.get("sources") if isinstance(payload, dict) else None) or []:
        info = (node.get("source_info") or {}) if isinstance(node, dict) else {}
        src = (info.get("resource_id") or {}).get("source")
        for ent in (node.get("entities") or []) if src else []:
            if not isinstance(ent, dict) or not ent.get("name") and not ent.get("entity_id"):
                continue
            eid = ent.get("entity_id") or f"{str(ent.get('entity_type') or 'field').lower()}:{src}:{ent['name']}"
            for v in ent.get("values") or []:
                if not isinstance(v, dict) or v.get("value") is None:
                    continue
                if len(str(v["value"])) > MAX_VALUE_CHARS and eid not in clipped:
                    clipped.append(eid)
                pair = [str(v["value"])[:MAX_VALUE_CHARS], str(v.get("search_text") or "")[:MAX_VALUE_CHARS]]
                have = kept.setdefault(eid, [])
                if pair in have:
                    continue
                if len(have) >= MAX_VALUES_KEPT:
                    cut += 1
                else:
                    have.append(pair)
            field = ".".join(eid.split(":", 2)[1:])
            starts = tuple(x.format(field=field) for x in _VALUES_NOT_CHECKED)
            if eid not in unchecked and any(w.startswith(starts) for w in warned):
                unchecked.append(eid)
    return {"values": kept, **({"values_cut": cut} if cut else {}),
            **({"values_clipped": clipped} if clipped else {}),
            **({"values_not_checked": unchecked} if unchecked else {})}


def card_joins(event: dict[str, Any]) -> dict[str, list[str]]:
    """The joins each source's card listed in one stored call: {source: [join names]}. A call stored
    before the join names were kept lists none."""
    out: dict[str, list[str]] = {}
    for card in ((event.get("rankedSummary") or {}).get("cards")) or []:
        if isinstance(card, list) and card and len(card) > 3:
            out.setdefault(card[0], [])
            out[card[0]] += [j for j in card[3] or [] if j not in out[card[0]]]
    return out


def query_shape(path: Any) -> dict[str, Any] | None:
    """A query's shape from its path report (`path.query`), or None when the
    server sent none."""
    q = (path or {}).get("query") if isinstance(path, dict) else None
    return q if isinstance(q, dict) else None


def query_fields(shape: dict[str, Any] | None) -> list[str]:
    """Every field a query reads, as its shape names them: grouped, filtered
    and aggregated, dotted when read through a join. In that order, each once."""
    s = shape or {}
    out: list[str] = []
    for f in [*(s.get("groupedBy") or []), *(s.get("filteredBy") or []), *(s.get("measures") or [])]:
        if f not in out:
            out.append(f)
    return out


def join_paths(shape: dict[str, Any] | None) -> list[str]:
    """The joins a query reads through: each dotted field's path less its last
    part (`customers.state` reads through `customers`)."""
    out: list[str] = []
    for f in query_fields(shape):
        head = f.rsplit(".", 1)[0] if "." in f else ""
        if head and head not in out:
            out.append(head)
    return out


# ---------------------------------------------------------------- each query that was run (ME1)

# One query that was run, as Measure and Collect store it: where it was sent
# (`model_path`, `givens`), what it entered (`source`, `view`), the joins it
# read through, every field it read (a field the query defines inline is
# recorded as the fields it reads), the shape's three parts, whether it
# failed and its error, and whether it is the answer's final query. `known`
# is False when the server gave no report of what the query reads, so
# `source` and `fields` are unknown rather than empty.
QUERY_RECORD = ("seq", "query", "model_path", "givens", "source", "view", "joins", "fields", "grouped",
                "filtered", "measures", "failed", "error", "final", "known")


def _paths(xs: Any) -> list[str]:
    """The plain dotted paths of a list; an expression (`count()`) is left out."""
    out: list[str] = []
    for x in xs or []:
        p = x.get("path") if isinstance(x, dict) else x
        if isinstance(p, list):
            p = ".".join(str(y) for y in p)
        if isinstance(p, str) and p and all(part.isidentifier() for part in p.split(".")) and p not in out:
            out.append(p)
    return out


def report_shape(report: Any) -> dict[str, Any] | None:
    """The query's shape (`query_shape`'s form) from the server's report of
    one query: a query response's `path` (or the response whole), or a logged
    access record (its `shape` and `fieldsRead`). None when it carries none."""
    r = report if isinstance(report, dict) else {}
    shape = query_shape(r.get("path")) if "path" in r else query_shape(r)
    if shape is not None:
        return shape
    acc = r.get("shape")
    if isinstance(acc, dict) and (r.get("source") or acc.get("source")):
        grouped, filtered = _paths(acc.get("dimensions")), _paths(acc.get("filteredDimensions"))
        measures = _paths(acc.get("measures"))
        # fieldsRead lists every field the compiled query read, an inline field's inputs included.
        for f in _paths(r.get("fieldsRead")):
            if f not in grouped and f not in filtered and f not in measures:
                measures.append(f)
        return {"sourceName": r.get("source") or acc.get("source"),
                **({"viewName": acc["view"]} if acc.get("view") else {}),
                "groupedBy": grouped, "filteredBy": filtered, "measures": measures}
    return None


def query_record(report: Any, *, query: str | None = None, seq: int | None = None,
                 model_path: str | None = None, givens: Any = None, error: str | None = None,
                 final: bool = False) -> dict[str, Any]:
    """One query that was run (QUERY_RECORD), from the server's report of it.
    `error` is the error the query met when it was run (the agent's own
    call, or the access record's); a query with one failed."""
    shape = report_shape(report)
    s = shape or {}
    return {"seq": seq, "query": query, "model_path": model_path, "givens": givens or None,
            "source": s.get("sourceName") or None, "view": s.get("viewName") or None,
            "joins": join_paths(shape), "fields": query_fields(shape),
            "grouped": list(s.get("groupedBy") or []), "filtered": list(s.get("filteredBy") or []),
            "measures": list(s.get("measures") or []), "failed": bool(error), "error": error or None,
            "final": bool(final), "known": shape is not None}


def final_record(records: Iterable[dict[str, Any]]) -> dict[str, Any] | None:
    """The answer's final query's record, or None. Score reads its fields; the
    earlier records are evidence for Diagnose."""
    return next((r for r in records if r.get("final")), None)


# ---------------------------------------------------------------- the figure an answer leads with

# A key figure of an answer's prose: a number with a decimal part, or one of
# KEY_FIGURE_MIN or more. A small whole number ("4 rows", "top 10") says how
# the answer is laid out, not what it found. Chosen by judgement.
KEY_FIGURE_MIN = 100
FIGURE = re.compile(r"(?<![\w.])-?\d[\d,]*(?:\.\d+)?")
# A whole number in this range, written with no comma and no decimal part, is
# read as a year: it says when, not what the answer found.
YEARS = (1900, 2100)
# A fenced block is a query the answer prints, not its prose: a date or a
# limit inside one is no figure the answer leads with.
FENCED = re.compile(r"```.*?```", re.S)


def figure_text(x: Any) -> str:
    """One value as the text two values are compared by: a number to two
    places, a string lowercased with its spaces squeezed."""
    if isinstance(x, bool) or x is None:
        return str(x).lower()
    if isinstance(x, (int, float)):
        return f"{float(x):.2f}"
    return " ".join(str(x).lower().split())


def answer_values(rows: Any) -> set[str] | None:
    """Every cell of a stored result, nested rows included, as text
    (figure_text). None when no result was stored."""
    if not isinstance(rows, list):
        return None
    out: set[str] = set()

    def walk(v: Any) -> None:
        if isinstance(v, dict):
            for x in v.values():
                walk(x)
        elif isinstance(v, list):
            for x in v:
                walk(x)
        else:
            out.add(figure_text(v))
    walk(rows)
    return out


def answer_figures(text: str | None) -> set[str]:
    """The key figures an answer's prose quotes, as numbers to two places."""
    out = set()
    for m in FIGURE.findall(text or ""):
        try:
            x = float(m.replace(",", ""))
        except ValueError:
            continue
        if "." in m or abs(x) >= KEY_FIGURE_MIN:
            out.add(figure_text(x))
    return out


def lead_figure(text: str | None) -> str | None:
    """The figure an answer leads with: the first key figure its prose quotes
    (answer_figures' test), a year left out, and a query it prints in a fenced
    block not read. None when it quotes none."""
    for m in FIGURE.findall(FENCED.sub(" ", text or "")):
        m = m.rstrip(",")   # "in 2025, of 4": the comma ends the clause, not the number
        try:
            x = float(m.replace(",", ""))
        except ValueError:
            continue
        year = "." not in m and "," not in m and YEARS[0] <= x <= YEARS[1]
        if not year and ("." in m or abs(x) >= KEY_FIGURE_MIN):
            return figure_text(x)
    return None


def holds_figure(rows: Any, figure: str | None) -> bool:
    """Does a query's result hold a figure (lead_figure's form): is it one of
    the result's cells, to two places? False for no figure or no result."""
    return bool(figure) and figure in (answer_values(rows) or ())


# ---------------------------------------------------------------- the query an answer rests on

# How an answer's final query was chosen (`final_query_source`), most telling
# first. An answerer that prints two queries ("the model's figure" and "a
# variant"), or runs a probe after its answer, leaves a choice. The figure the
# answer leads with settles it: the query whose own result holds that figure
# is the one the answer rests on. Only when the figure settles nothing does
# the order of the answer decide.
#   lead_figure  the answer left a choice (it printed several queries it ran,
#                or printed none and ran several), and this is the one whose
#                own result holds the figure the answer leads with
#   declared     the query it printed last, of the ones it ran
#   last_ok      it printed none: the last one the server answered
#   last         nothing narrows it: the last one it ran. A warning: a probe
#                may be standing in for the answer's query
FINAL_QUERY_SOURCES = ("lead_figure", "declared", "last_ok", "last")
# Rows of another query's result kept on the attempt when that result holds
# the leading figure (`lead_queries`), so Score can show them to the judge.
# The judge is shown this many rows of any result. Chosen by judgement.
LEAD_ROWS_KEPT = 60
LEAD_QUERIES_KEPT = 3


def rests_on(printed: list[str], answered: list[str], holders: Iterable[str]) -> tuple[str | None, str | None]:
    """(query, FINAL_QUERY_SOURCES word) for the query an answer rests on, or
    (None, None) when the server answered none of its queries.

    `printed` are the queries the answer printed in fenced blocks that it also
    ran, in the order printed; `answered` the queries the server answered
    without an error, in the order run; `holders` those whose own result, as
    the transcript stored it, holds the figure the answer leads with. Each is
    the query's text as the caller compares queries.

    A choice among several is settled by the leading figure: the last of them
    that holds it. With one printed query the answerer said which, and that
    stands whatever it holds (Score tells the judge when the rows it re-runs
    do not hold the figure and another query's did). With no figure, or none
    of the choices holding it, the order decides as before."""
    held = set(holders)
    choices = list(dict.fromkeys(printed)) or list(dict.fromkeys(answered))
    if len(choices) > 1:
        settled = [q for q in choices if q in held]
        if settled:
            return settled[-1], "lead_figure"
    if printed:
        return printed[-1], "declared"
    if answered:
        return answered[-1], "last_ok"
    return None, None


# ---- A full measurement, and a measurement a person voided ----
# Two facts of a Measurement that every count reads: whether it measured every question once (full), and
# whether a person took it out of every number (voided). Each is stored on the measurement's row.
FULL_MEASUREMENT_VERSION = 1
MEASUREMENT_VOID_VERSION = 1


def full_measurement(status: str | None, rerun: int | None, selection: str) -> bool:
    """The one definition of a full measurement (measurement.full): complete,
    not a rerun, and of every question. An empty selection is `all`, as on a
    row stored before selections existed; `focus` and `rerun` are not."""
    return status == "complete" and rerun is None and (selection or "all") == "all"


def voided_measurements(void_rows: Iterable[dict[str, Any]]) -> set[str]:
    """The run ids of the measurements a person voided (`R void --run`, one stored row each). A voided
    measurement is no run of its check or round, and no number counts it."""
    return {r["run_id"] for r in void_rows if r.get("run_id")}


# ---- Whose measurement it is ----
# A measurement the workflow named (R's run label) while the run was going is the run's. One box.py made
# alone is named by its Measurement's id. One stored under a run's name after the run's last step ended
# was added to the record by a person or a script. Neither of those is a try of a run's check, the
# check the run stands on, or a number of the run.
MADE_BY_VERSION = 2  # 2: a run still going has no end (loop_rules.run_ended_at), so nothing it makes is after it
MADE_BY = ("run", "box", "after_run")
# The instrument each loop's own number is read from; '' is a row written before the column existed.
LOOP_INSTRUMENT = {"quality": ("answer", ""), "latency": ("replay", "")}


def made_by(run_id: str, measurement_id: str | None, started_at: str | None = None,
            run_ended_at: str | None = None) -> str:
    """Who made a stored measurement row (MADE_BY): `box` when its name is
    its Measurement's id; `after_run` when it started after its workflow
    run's last step ended (`run_ended_at`, loop_rules.run_ended_at); else
    `run`. The two times are compared as instants."""
    if (measurement_id or "") == run_id:
        return "box"
    if started_at and run_ended_at and instant(started_at) > instant(run_ended_at):
        return "after_run"
    return "run"


# The Scorecard that counts for a run the workflow named: the first made of its Measurement. One box.py made of
# it later is its own. Store.run_scorecard_row and the stored fact (measurement.scorecard_id) both ask here.
RUN_SCORECARD_VERSION = 1


def run_scorecard(run_id: str, measurement_id: str | None, scorecards: Iterable[dict[str, Any]]) -> dict[str, Any] | None:
    """The `scorecard` row that counts for the run named `run_id`, whose Measurement is `measurement_id`: the
    first of that Measurement's (by `at`, then id). None when the row is a box's (made_by) or no Scorecard
    of it is stored."""
    if not measurement_id or made_by(run_id, measurement_id) == "box":
        return None
    return min((s for s in scorecards if s.get("measurement_id") == measurement_id),
               key=lambda s: (s.get("at") or "", s["scorecard_id"]), default=None)


def instant(at: str) -> datetime.datetime:
    """A stored time as an instant; one with no zone is UTC."""
    d = datetime.datetime.fromisoformat(str(at).replace("Z", "+00:00"))
    return d if d.tzinfo else d.replace(tzinfo=datetime.timezone.utc)


def loop_measurement(kind: str | None, instrument: str | None, run_id: str, measurement_id: str | None) -> bool:
    """Is this row one of a loop's own numbers: not a box's, and of its loop's
    full instrument (an answer run for quality, a replay for latency)? A
    search check and a simulation are measurements of another kind."""
    return made_by(run_id, measurement_id) != "box" and (instrument or "") in LOOP_INSTRUMENT.get(kind or "", ())


USABLE_REPLAY_VERSION = 1


REPLAY_NUMBERS_VERSION = 1


def replay_numbers(items: Iterable[dict[str, Any]]) -> dict[str, float | None]:
    """A replay's numbers from its stored items, for the Scorecard
    fixture_values.replay_values makes of a test fixture's replay written as
    the old timing rows (which made none): the typical query (`p50_ms`) and the time
    the slowest 5% take (`p95_ms`), each query counted as often as it runs
    (`times_run`, 1 when the workload does not say), and the typical times
    added up (`total_ms`). Every query with a time counts, as the history
    model's replay_totals counts them."""
    timed = [(float(i["median_ms"]), int(float(i.get("times_run") or 1))) for i in items
             if i.get("median_ms") not in (None, "")]
    return {"p50_ms": weighted_percentile(timed, 0.5), "p95_ms": weighted_percentile(timed, 0.95),
            "total_ms": sum(ms for ms, _ in timed) if timed else None}


def usable_replay(kind: str | None, status: str | None, p50_ms: float | None, voided: bool) -> bool:
    """A replay that measured something: it ran to its end (`complete`, with
    too many failed queries included), it has a typical time, and nobody
    voided it."""
    return kind == "latency" and status == "complete" and p50_ms is not None and not voided


# ---- A try, and a try measured in parts ----
TRY_VERSION = 1


def try_key(workflow_run_id: str | None, check_n: Any, side: str | None, run_id: str) -> str:
    """The try a measurement belongs to: its check and side when it is a try
    of a check, else itself. The parts of a try measured in parts (one
    measurement a slice of the set) share a key."""
    return f"{workflow_run_id}|{int(check_n)}|{side}" if workflow_run_id and check_n not in (None, "") and side \
        else run_id


def try_totals(parts: Iterable[dict[str, Any]]) -> dict[str, Any]:
    """A whole try from its parts: their passes and questions added up.
    `parts` are the measurements of one `try_key`, each with its own
    `passed` and `questions`; one that has no answers yet adds nothing."""
    counted = [p for p in parts if p.get("questions") is not None]
    return {"passed": sum(int(p.get("passed") or 0) for p in counted),
            "questions": sum(int(p["questions"]) for p in counted), "parts": len(counted)}


# ---- A replay's shares ----
REPLAY_SHARES_VERSION = 1
INSTANT_MS = 1000
SLOW_MS = 5000


def replay_shares(rows: Iterable[dict[str, Any]]) -> dict[str, float | None]:
    """Of a replay's timed queries, each counted as often as the workload
    runs it (`count`, 1 when it does not say): the share under INSTANT_MS
    (`share_instant`) and the share over SLOW_MS (`share_slow`). None for a
    share no query is in, so "none were slow" is told from 0% by the reader
    that needs to."""
    timed = [(float(r["median_ms"]), r.get("count") or 1) for r in rows if r.get("median_ms") is not None]
    total = sum(c for _, c in timed)
    instant = [c for ms, c in timed if ms < INSTANT_MS]
    slow = [c for ms, c in timed if ms > SLOW_MS]
    return {"share_instant": sum(instant) / total if instant and total else None,
            "share_slow": sum(slow) / total if slow and total else None}
