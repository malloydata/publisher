---
name: eval-transcript-review
description: 'Review how an analytics agent behaved in a sample of chat transcripts against a rubric, with no golden: faithful answers, queries that used what search returned, no wasted calls, recovery from errors. Use on real traffic or a run of the evaluation loop. Never says whether an answer was right (eval-loop).'
---

# Review chat transcripts

A pass rate says whether answers were right, not whether the agent got there
well, and real traffic has no golden at all. This skill reviews behaviour: one
transcript at a time, against a rubric, with evidence for every finding.

Use it on a sample of real traffic, beside an eval run's scores to explain
them, or before changing the answering skills to find the habit worth fixing.

## What it needs

- **Transcripts.** Either a run of the evaluation loop (`--loop` and `--run`), or
  files in the event shape Claude Code writes, such as its session files
  (`--transcripts`). Of a run it reads the working questions only: a held-out one
  is not for whoever edits the model.
- **Optionally, the package.** With `--mcp-url` (and `--mcp-server`, the name
  its tools are registered under) the reviewer can call get_context and
  execute_query on the package the transcript used.
- **A rubric.** `rubric.md` beside this file is the default. `--rubric` names
  another.

## How to run it

```bash
S=skills/eval-transcript-review/scripts
# Facts only, over everything, in seconds:
python3 $S/review_transcripts.py --out /tmp/review --transcripts '<folder>/*.jsonl' --facts-only
# A reviewed sample:
python3 $S/review_transcripts.py --out /tmp/review --loop <loop folder> --run <run id> \
    --sample 20 --mcp-url http://localhost:4040/mcp
```

It writes `facts.jsonl`, `reviews.jsonl`, `summary.json` and `summary.md` to
`--out`.

## The facts come first

`transcript_facts.py` counts what a script can:

- every call in order, and whether it came back ok, with an error, empty or thin;
- calls repeated with the same input, and get_context calls that list instead of
  search;
- every package a call named;
- what the agent did after each error, empty or thin result;
- figures in the answer that no tool result holds.

That last list holds leads, not findings: the reviewer checks each.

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
6. **Pick the owner that would fix it.** The rubric says what each owner means,
   and each check says which ones fit it.
7. **Reply with the JSON the prompt asks for.** Nothing after it.

Be fair to a short transcript. Two calls that answer the question are efficient.
A refusal that names what the model lacks is a pass for `refusal`; name the gap
in the reason.

## Reading the summary

`summary.md` gives each check's pass rate, then failures grouped by check and
owner, largest first, with the most confident examples. Say how many
transcripts a rate rests on, and quote the examples. What to do with a group:

- `agent`: a habit of the answering skills (malloy-analysis and its
  references). Fix the skill, then review a fresh sample.
- `model`: a description or definition to add or fix. This was judged from
  transcripts and not tested, so run a query for the claim before you edit
  (`skill:eval-loop`, `reference/improve.md`).
- `engine`: search missed a field whose description fits. Send the same search
  again (`skill:eval-loop`, `reference/search-check.md`) before you say so.

## Limits

- Judged by an agent, so it varies. Read a check's examples before trusting a
  small change in its rate.
- Without data tools, `faithful` and `used_retrieved` are judged from the
  transcript alone, which can miss a result the transcript cut.
- A transcript rebuilt from hosted logs may lack prose between calls, and some
  hosts log no results; the facts then say a call has no result.
