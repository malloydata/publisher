"""What tests share: small hand-built values, and quiet_git. Not used outside tests."""
from __future__ import annotations

import json
import os
import pathlib
from typing import Any

from boxes import values



def quiet_git() -> None:
    """Turn background maintenance off for every git this process starts. After a commit git goes on tidying the
    repository on its own, and a test that then deletes its folder can find a lock file gone under it."""
    if "maintenance.auto" in os.environ.values():
        return
    n = int(os.environ.get("GIT_CONFIG_COUNT") or 0)
    for i, (key, value) in enumerate((("maintenance.auto", "false"), ("gc.auto", "0")), n):
        os.environ.update({f"GIT_CONFIG_KEY_{i}": key, f"GIT_CONFIG_VALUE_{i}": value, "GIT_CONFIG_COUNT": str(i + 1)})


quiet_git()

SALES = "measure:order_items:total_sales"
SPEND = "measure:customers:total_spend"
CAT = "dimension:order_items:category"

# Four cases: one search finds exactly and first, one it misses, one with no
# key, and one whose request fails.
CASES = [
    {"qid": "found", "question": "Revenue by category?", "split": "dev",
     "expectedEntities": {"required": [CAT]}, "coverage": "covered",
     "searchTargets": [{"target_type": "measure", "search_text": "revenue",
                        "expectedEntities": {"required": [SALES]}}]},
    {"qid": "missed", "question": "Who spent most?", "split": "dev",
     "searchTargets": [{"target_type": "measure", "search_text": "spend",
                        "expectedEntities": {"required": [SPEND]}}]},
    {"qid": "nogolden", "question": "Anything?", "split": "dev",
     "searchTargets": [{"target_type": "measure", "search_text": "anything"}]},
    {"qid": "broken", "question": "Fails?", "split": "dev",
     "searchTargets": [{"target_type": "measure", "search_text": "fails",
                        "expectedEntities": {"required": [SALES]}}]},
]


def response(*ids: str, text: str) -> dict[str, Any]:
    by: dict[str, list] = {}
    for eid in ids:
        by.setdefault(eid.split(":")[1], []).append(
            {"entity_id": eid, "matched_targets": [{"search_text": text}]})
    return {"retrieval": "lexical",
            "sources": [{"source_info": {"resource_id": {"source": s}}, "entities": e} for s, e in by.items()]}


def send(args: dict[str, Any]) -> Any:
    """A fake get_context. Records every request it was sent in SENT."""
    SENT.append(json.loads(json.dumps(args)))
    text = args["search_targets"][0].get("search_text")
    if text == "fails":
        raise OSError("connection refused")
    if text == "revenue":
        return response(SALES, CAT, text=text)
    return response(SALES, text=text)


SENT: list[dict[str, Any]] = []


def write_set(root: pathlib.Path) -> pathlib.Path:
    d = root / "set"
    d.mkdir(parents=True, exist_ok=True)
    (d / "cases.jsonl").write_text("".join(json.dumps(c) + "\n" for c in CASES))
    (d / "set.json").write_text(json.dumps({"name": "tiny"}))
    return d


SUBJECT = values.Subject(content_hash="c0ffee", environment="e", package="p", model_path="m.malloy",
                         mcp_url="http://localhost:1/mcp", publisher="http://localhost:2",
                         search_mode="lexical", gate="no embedding provider")


# Golden's routes for the fixture's model version: one route each, on its
# source. "nogolden" has none, so search cannot be judged for it.
ROUTE_NEEDS = {"found": [CAT, SALES], "missed": [SPEND], "broken": [SALES]}


def routes(w: values.Workload, needs: dict[str, list[str]] | None = None) -> values.Routes:
    """A Routes value: each qid's one route reads its needs on their source."""
    shas = {x["qid"]: x["golden_sha"] for x in w.shas}
    items = [{"qid": q, "golden_sha": shas.get(q, ""), "state": "reproduces", "missing": [],
              "routes": [{"query": "run: x", "reading": 0, "source": n[0].split(":")[1], "view": "", "joins": [],
                          "fields": [x.split(":")[2] for x in n], "needs": n, "state": "reproduces", "note": ""}]}
             for q, n in sorted((needs or ROUTE_NEEDS).items())]
    return values.Routes(workload_id=w.id, subject_id=SUBJECT.id, content_hash=SUBJECT.content_hash, items=items)


def chain(root: pathlib.Path) -> tuple[values.Workload, values.Measurement, values.Golden, values.Scorecard]:
    """Pin, Measure and Score over the four cases, with the fake server."""
    from boxes import measure_search, pin, score_search
    set_dir = write_set(root)
    w = pin.workload(set_dir)
    m = measure_search.measure(w.items, SUBJECT, w.id, send)
    k = score_search.goldens(set_dir, w.id)
    return w, m, k, score_search.score(m, k, w, routes=routes(w))


def scorecard(items: list[tuple[str, str, float | None]], **over: Any) -> values.Scorecard:
    """A scorecard from (qid, status, score) triples."""
    from boxes import score_search
    fields = dict(instrument="search", measurement_id="ms-1", golden_id="ky-1", workload_id="wl-1",
                  workload_version="v1", subject_id="sb-1", search_mode="lexical",
                  statuses=list(score_search.STATUSES),
                  items=[{"qid": q, "status": s, "score": x} for q, s, x in items],
                  totals={"search_outcome_score": None})
    fields.update(over)
    return values.Scorecard(**fields)
