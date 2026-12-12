---
name: eval-transcript-review
description: 'Review how an analytics agent behaved in a sample of chat transcripts, against a rubric, with no answer key. Checks that the answer is faithful to what the tools returned, that queries used what search returned, that no calls were wasted, that the agent recovered from errors and thin results, that it used the right package, and that it handled undefined terms and refusals the way malloy-analysis says. A script works out the countable facts first; one reviewer agent per transcript judges the rest and may re-run queries to check a claim. Use on real traffic samples or on any eval run, to find agent, model and search problems a pass rate hides. Never scores an answer against a key (eval-answer) or edits anything (eval-improve).'
---

# Review chat transcripts

A pass rate says whether answers were right. It does not say whether the agent
got there well. An agent can reach a right number by guessing a field name, or
a wrong one by ignoring the field search handed it. A sample of real traffic
has no answer key at all. This skill reviews behaviour instead: one transcript
at a time, against a rubric, with evidence for every finding.

## When to use it

- On a sample of real chat transcripts, to see whether the agent behaves well
  on traffic nobody wrote a key for.
- After an eval run, beside its scores, to explain them: which failures were
  the agent's habits, which were the model's docs, which were search.
- Before changing the answering skills, to find the habit worth fixing.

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
and owner into the run's `findings.jsonl`, so the improve step reads model
findings the same way it reads eval-diagnose's.

## The facts come first

`transcript_facts.py` works out what a script can count, so the reviewer spends
its turns on judgement:

- every call in order, and whether it came back ok, with an error, empty or thin;
- calls repeated with the same input, and get_context calls that list instead of
  search;
- every package a call named;
- what the agent did after each error, empty or thin result;
- names a query used that no search result held, and names only a file showed;
- figures in the answer that no tool result holds.

The last two lists are leads, not findings. A query defines names of its own,
and an answer may state a sum or share it worked out. The reviewer checks each.

## How to review one transcript

You are the reviewer. You hold the transcript, its facts and the rubric. There
is no answer key, and you must not look for one.

1. **Read the question and the final answer first.** Know what was asked and
   what was claimed before reading the calls.
2. **Walk the calls in order.** For each, note what it asked and what came back.
   Read the transcript file when a result was cut in your prompt.
3. **Answer every check in the rubric.** For each: `pass`, `fail` or `na`; for a
   failure, the owner; a confidence from 1 to 10; one line of reason; and
   evidence, as call numbers (`#4`) or `answer`, with a short quote.
4. **Check leads before you fail on them.**
   - A figure in no tool result: redo the arithmetic from the results. If it is
     a sum, share or difference of them, it is faithful.
   - A name no search returned: look for it as a name the query defined, a join
     alias, or a field in a result's doc. Only a name from nowhere is a guess.
5. **Use the data tools only to settle a lead** (when you have them). Re-run the
   query an answer relied on when the transcript cut its result. Search with the
   question's own words when you suspect a better field existed. A handful of
   calls at most; you are checking, not answering.
6. **Pick the owner that would fix it.** The owners are eval-diagnose's:
   `agent-skill` for how the agent worked; `model` when the model's docs or
   definitions misled it or lack what was needed; `retrieval` when the right
   field exists, its docs fit the question, and search still did not return it;
   `package-skill` and `dataset` as eval-diagnose defines them; `platform` when
   a tool or the host failed. A `platform` failure is reported and never becomes
   a model issue.
7. **Reply with the JSON the prompt asks for.** Nothing after it.

Be fair to a short transcript. Two calls that answer the question are efficient.
A refusal that names what the model lacks is a pass for `refusal`, and a gap for
the model.

## Reading the summary

`summary.md` gives each check's pass rate, then failures grouped by check and
owner, largest first, with the reviewer's most confident examples. Read it the
way eval-report reads a run: a pass rate over a sample is a draw, so say how
many transcripts it rests on, and quote the examples, not just the rate.

What to do with a group:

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
- Results are files today. Stored rows would go beside the history tables as a
  table keyed by transcript and check, when there is a reason to chart them.
