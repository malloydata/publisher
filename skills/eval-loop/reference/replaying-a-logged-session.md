# Scoring a session that ran somewhere else

`reference/log-scrape.md` turns logged traffic into cases to answer fresh. This
file scores an agent that already ran somewhere you do not control, from its
record, with the same loop. The rule: **what the source recorded decides what
the run may claim.**

## The three tiers

The tier is pinned in `run.json` as `source` and `sourceTier` and stated in the
report.

| Tier | The source carries | You can measure | You cannot |
|---|---|---|---|
| **T1** | the tool calls: what was searched for, what came back, what query ran | retrieval recall and precision, the bare-target rate, scoping mistakes, whether the query was constructible | anything about the answer |
| **T2** | plus the agent's visible prose | all of the above, and a judged verdict | contamination |
| **T3** | plus a host-side tool log of every tool, not just the MCP ones | all of the above, and contamination decided | nothing |

A run this harness spawned is always T3.

**T1 has no pass rate.** Every attempt scores `verdict: null` with reason
`no_answer_captured`. Report retrieval numbers and the tier; never set a pass
rate beside them. A T1 `final_query` is the last thing that ran, not the
answer's query: do not build a construction argument on it alone.

**T2 cannot decide contamination**, so `contaminated` is `"unknown"`, which the
ledger treats as not clean. Never write `false` there.

## How to run one

1. **Have cases first.** `fetch_transcripts.py` reads each case's `source` as
   the id of the turn that produced it (the request id `skill:eval-import`
   tells a log scrape to keep). A case with no `source` is named and skipped.
2. **Fetch.** `fetch_transcripts.py --set <set> --out <runDir> --tier T1|T2
   --mcp-url <url> --hosted-mcp-server <name> --logs-scope <org>/<env>/<pkg>`
   writes `artifacts/<qid>/answerer.jsonl` per case, one query per source
   (each a `claude -p`, about $0.10). It writes no ledger event. When any query
   fails or is cut at `--row-limit`, it writes nothing and exits 1.
3. **Score.** `run_baseline.py --set <set> --out <runDir> --rebuild --rejudge
   --target platform --environment <org> --package <workspace>`.
4. **Read the empty-case warning.** An id that matched no rows is a fetch
   problem, not an agent that did nothing.
5. **Optional: replay the logged searches.** `targets_from_run.py --run
   <runDir> --set <set> --write` (in `skill:eval-import`) copies each case's
   logged `get_context` searches onto it as `searchTargets`; `eval.py replay`
   then resends them after a change (`reference/retrieval-replay.md`).

## A case is a turn, not a session

A session can hold several questions. Fetch the turn (`--unit turn`, the
default); `--unit session` is for a host that logs no turn id.

When a host logs the ranked results apart from the agent's tool log, the fetch
takes the tool log as the list of calls and attaches each search's results when
the session matches, the time is within a few seconds, and the targets are
identical. A search with no match is reported as unmeasured, not empty.

## The same question, asked many times

Score every logged answer. `--source-map` takes a JSON object of qid to a turn
id or a list of them; with lists, one fetch writes `<out>/attempt-1/`,
`<out>/attempt-2/` ..., each a run holding the Nth answer of every case. Score
each with `run_baseline.py --rebuild --rejudge`, then:

```bash
python3 agreement.py --runs <out>/attempt-*
```

It prints per case the number of answers, verdicts by outcome, how many ran no
query, which packages answered, and names cases that both passed and failed.
Such a case's pass share is the measurement. `flip_table.py` compares two runs
of a changed configuration.

## A logged run is not pinned to one package

A logged session was never given `--scope`. For a run whose `source` is `logs`,
`run.json` leaves `targetVersion` empty and records `queriedPackages`, and each
attempt carries the `environment/package@version` its queries ran against (no
`@` when the call named no version). The summary warns when a set was answered
from more than one package. It replaces two warnings for a logged run: the
answerer's skills and lexical retrieval.

## Third-party clients: `--unit window`

Some clients send no session or turn id and the host logs none of their prose.
`--unit window` takes a case's id as the search that carried the question and
collects that person's later session-less searches and `surface = 'mcp'`
queries in the same organization, stopping at a 30-minute gap
(`--window-gap-minutes`), a search for a different question, or two hours
(`--window-max-minutes`). It is a reconstruction from timing and can merge two
questions, so a window case is always T1 and never takes a verdict.

**Your own checks are in the logs.** Filter your own address out of a pull, or
the set measures your session.

## Number goldens against a hosted truth package

A number golden is verified by re-deriving it through a truth package the
answerer cannot reach. On a hosted target, publish the truth package outside
the workspace the answerer is scoped to and point the check at it:

```bash
python3 verify_goldens.py --set <set> --truth-mcp-url <url> \
    --hosted-mcp-server <name> --truth-organization <org> --environment <env>
```

`run_baseline.py` takes `--truth-mcp-url`, `--truth-organization` and
`--truth-environment` for its pre-run check. Queries go through
`hosted_query.py`. A truth package named like the package under test is
refused, and a result the host cut at its row limit is an error.

## The defaults are one host's request-log package

`--logs-model-path` and the four `--source-*` flags default to one host's
request-log package (`request_logs.malloy`: `get_context_calls`,
`agent_tool_calls`, `agent_replies`, `conversations`). Its `columnar-v1` rows
are read beside Publisher's `result` list. Another host passes its own flags.

## Pass the per-call error, or the judge gets the wrong query

The final query is the last call the server answered. If the log carries no
per-call outcome, every call looks successful and the judge gets whatever ran
last, often a broken query the agent then fixed. Map the host's logged compile
error to the row's `error` field.

## Re-execution: do not build one

A logged answer hit the host, so re-executing its query on a local copy scores
nothing. `--target platform` already sets `reexec = False`, tells the judge the
predictions were not re-executed, and skips the model-source lint. Say in the
report that verdicts rest on the answer text and the golden alone. The
`expectedEntities` lint does not run either, so check the needs with the set
audit against a local Publisher serving the same package version:
`python3 scripts/set_audit.py --set <set> --publisher <url> --environment
<env> --package <package>` (`sizing-a-set.md`, "The set audit").

## What does not carry across targets

**Entity ids may not be portable.** Some hosts name a joined field by its full
path (`hiring_manager.employee_count`) where Publisher reports `employee_count`
on the joined source. Do not compare retrieval recall across such targets on
one set; check a few ids by hand first.

**Query results are not logged**, only the query text and sometimes its
compile errors.

## Sanity checks before you trust a pull

- Read one session you can identify by hand: does the search text match what
  the person asked?
- Compare the call count with the host's own view of that session; a row limit
  silently truncates.
- Read the tier line. A T2 fetch with no prose for a session is written as T1
  for that session. If every session downgrades, the host does not serve the
  prose source and you have a T1 run.
