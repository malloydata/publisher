---
name: eval-transcript-review
description: 'Review how an analytics agent behaved in a sample of chat transcripts, against a rubric, with no golden. Checks that the answer is faithful to what the tools returned, that queries used what search returned, that no calls were wasted, that the agent recovered from errors and thin results, that it used the right package, and that it handled undefined terms and refusals the way malloy-analysis says. A script works out the countable facts first; one reviewer agent per transcript judges the rest and may re-run queries to check a claim. Use on real traffic samples or on any eval run, to find agent, model and search problems a pass rate hides. Never scores an answer against a golden (eval-answer) or edits anything (eval-improve).'
---

# Review chat transcripts

A pass rate says whether answers were right, not whether the agent got there
well, and real traffic has no golden at all. This skill reviews behaviour: one
transcript at a time, against a rubric, with evidence for every finding.

Use it on a sample of real traffic, beside an eval run's scores to explain
them, or before changing the answering skills to find the habit worth fixing.

## What it needs

- **Transcripts.** Any of: a run directory's `artifacts/<qid>/answerer.jsonl`;
  a transcript rebuilt from hosted logs by `eval-loop/scripts/fetch_transcripts.py`;
  a Claude Code session file. All three share one event shape.
- **The question**, when the transcript does not hold it: `--set` names the set
  whose `cases.jsonl` has it. A spawned answerer's transcript does not hold its
  prompt.
- **Optionally, the package.** With `--mcp-url` (and `--mcp-server`, the name
  its tools are registered under) the reviewer can call get_context and
  execute_query on the package the transcript used.
- **A rubric.** `rubric.md` beside this file is the default. A set can keep its
  own as `review-rubric.md`; `--rubric` names any other.

## How to run it

```bash
S=skills/eval-transcript-review/scripts
# Facts only, over everything, in seconds:
python3 $S/review_transcripts.py --out /tmp/review --transcripts '<runs>/*/artifacts/*/answerer.jsonl' --facts-only
# A reviewed sample:
python3 $S/review_transcripts.py --out /tmp/review --run <run-dir> --set <set-dir> \
    --sample 20 --mcp-url http://localhost:4040/mcp
```

It writes `facts.jsonl`, `reviews.jsonl`, `summary.json` and `summary.md` to
`--out`. `--findings <run>` also writes one open `issue` event per failed check
and owner (not `platform`) into the run's `findings.jsonl`, with `primary_code`
`REVIEW-<CHECK>` and `sufficiency` `unknown`: it was judged from transcripts, not
probed. `improve.py` picks up a `model` or `package-skill` one like any other
open finding, and the improver probes it first (eval-improve, boundary 1).

## The facts come first

`transcript_facts.py` counts what a script can:

- every call in order, and whether it came back ok, with an error, empty or thin;
- calls repeated with the same input, and get_context calls that list instead of
  search;
- every package a call named;
- what the agent did after each error, empty or thin result;
- the fields a query read, as the served model reports them, that no search
  result held, and those only a file showed (unknown when no record of what the
  queries read sits beside the transcript: the eval loop's Measure writes one);
- figures in the answer that no tool result holds.

The last two lists are leads, not findings: the reviewer checks each.

## How to review one transcript

You are the reviewer. You hold the transcript, its facts and the rubric. There
is no golden, and you must not look for one.

1. **Read the question and the final answer first.**
2. **Walk the calls in order**: what each asked and what came back. Read the
   transcript file when a result was cut in your prompt.
3. **Answer every check in the rubric.** For each: `pass`, `fail` or `na`; for a
   failure, the owner; a confidence from 1 to 10; one line of reason; and
   evidence, as call numbers (`#4`) or `answer`, with a short quote.
4. **Check leads before you fail on them.** A figure that is a sum, share or
   difference of results is faithful. A name the query defined, a join alias or
   a field in a result's doc is not a guess.
5. **Use the data tools only to settle a lead** (when you have them): re-run a
   query whose result the transcript cut, or search with the question's words
   when you suspect a better field. A handful of calls at most.
6. **Pick the owner that would fix it**, from the owners eval-diagnose defines
   (its SKILL.md, "Components, in order"), or `platform` when a tool or the host
   failed. Each rubric check says which owners fit it.
7. **Reply with the JSON the prompt asks for.** Nothing after it.

Be fair to a short transcript. Two calls that answer the question are efficient.
A refusal that names what the model lacks is a pass for `refusal`; name the gap
in the reason.

## Reading the summary

`summary.md` gives each check's pass rate, then failures grouped by check and
owner, largest first, with the most confident examples. Say how many
transcripts a rate rests on, and quote the examples. What to do with a group:

- `agent-skill`: a habit of the answering skills (malloy-analysis and its
  references). Fix the skill, then review a fresh sample.
- `model`: a doc or definition to add or fix. It goes to eval-improve as an
  issue, like any model finding.
- `retrieval`: search missed a field whose docs fit. Confirm it with a fixed
  replay (`eval-loop/scripts/retrieval_replay.py`) before calling it the
  engine's, as eval-diagnose says.

## Limits

- Judged by an agent, so it varies. Read a check's examples before trusting a
  small change in its rate.
- Without data tools, `faithful` and `used_retrieved` are judged from the
  transcript alone, which can miss a result the transcript cut.
- A transcript rebuilt from hosted logs may lack prose between calls, and some
  hosts log no results; the facts then say a call has no result.
