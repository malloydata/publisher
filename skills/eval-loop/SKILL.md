---
name: eval-loop
description: 'Measure and improve how well agents answer questions on a Malloy package: turn questions into a set with goldens, score answers, find why one failed, keep only the model edits the evidence supports, check a golden, speed up queries. Not for one stored table (malloy-materialization).'
---

# The Evaluation Loop

The loop finds out whether agents answer questions rightly on a Malloy package, and makes the model better
where they do not. It also finds the stored tables that would make slow queries faster.

You conduct it with one script, `scripts/loop.py`, and three commands. The script does the work that has to be the
same every time. It stops and asks you for the work that takes judgement.

```bash
python3 <eval-loop>/scripts/loop.py next   --loop DIR          # do the next step, or say what is wanted from you
python3 <eval-loop>/scripts/loop.py submit --loop DIR FILE     # hand in what `next` asked for
python3 <eval-loop>/scripts/loop.py status --loop DIR          # where the run stands
```

`<eval-loop>` is this skill's folder. `DIR` holds `loop.toml`, which names the package, the server and the models that
answer and judge.

**Read `reference/small-loop.md` before the first command.** It says what each step asks of you, when an edit is
kept, and how to set a loop up.

The eval skills are experimental. The rows can change shape in any release. Older rows are refused, not converted.

## Pick the kind of run

| The request | First command |
|---|---|
| Fix wrong answers, one or many | `loop.py next --loop DIR` |
| "How good is this model?" Change nothing | `loop.py next --loop DIR --kind measure_quality` |
| Make its queries faster | `loop.py next --loop DIR --kind improve_latency` |
| "How fast is it?" Change nothing | `loop.py next --loop DIR --kind measure_latency` |

`--kind` starts a run. After that, plain `next` goes on with it, until it says the run is over.

**One wrong answer.** When the set holds the question as a working one, start an improve run and aim the edit at it.
The whole set is still measured, because an edit that mends one question can break another. When the set does not hold
it, add it first (`reference/import.md`).

## The seven steps

| Step | What happens | Who |
|---|---|---|
| **Pin** | The run records the version of the model that is served, and runs every golden's query on it | the script |
| **Measure** | A fresh agent answers each question, three times. It gets the question and the Malloy tools, nothing else | the script |
| **Score** | A fresh judge compares each answer with its golden, told only `reference/judge.md`. Search is scored too: did it return the fields that the golden's query reads? | the script |
| **Diagnose** | Why is each question not right on every try, and who owns the fix? | you (`reference/diagnose.md`) |
| **Propose** | One small edit to the model | you (`reference/improve.md`) |
| **Compare** | The same questions on the edited model: which gained, which lost | the script |
| **Decide** | Keep the edit, drop it, or leave it for a person. Edits that made search find more stay unless the answers got worse, or the agents' own searches lost a field, which a person decides; any other edit has to make more answers right. A dropped edit is taken out of the files | the script |

After a decision the run goes back to Diagnose or Propose, until nothing is left to mend or three edits in a row are not
kept. A measure run ends after Score. A run about speed has the same steps over queries in place of questions:
`reference/small-loop.md`, "Working on speed".

## Rules

- **The answering agent knows nothing of the test.** Never tell it of a golden, a set or an evaluation, and never put a
  question or a golden where its tools can read it.
- **You read the goldens `next` shows you and no others.** Some questions are held out. Do not open the set's folder or
  the loop's rows to find them.
- **Diagnose before you edit.** Score first, then find the cause, then make the smallest edit.
- **You never accept your own edit.** The script decides.
- **Write in the model what a thing means, never an answer.** No question text, question id or expected value in a
  name, a description or a comment.
- **Do not invent a business meaning.** When neither the model nor a golden states it, submit `needs_person`.
- **A wrong golden is a person's to change.** Never bend the model to match it, and never reword a question to suit it.
- **A question right on some tries and wrong on others is a failure.** Mend it like any other.
- **Do not commit, merge or publish.** The kept edits are in the files when the run ends. A person commits them.
- **When something breaks the same way twice, stop and say so.** Do not repair the scripts in the middle of a run.

## Roles

| Role | Sees |
|---|---|
| **Answering agent** | the question, and the Malloy tools `get_context` and `execute_query` |
| **Judge** | the question, the golden, the answer, and the queries the agent ran with their rows |
| **You** | what `next` prints, the model's files, and the data |
| **A person** | everything. They approve goldens, choose where tables are kept, pick tables, commit and publish |

## See the results

`status` says what a run found, in text. The pages that show it are a Malloy package. They hold the goldens, so serve
them on a server that no answering agent can reach.

```bash
mkdir -p RESULTS && cp -R <eval-loop>/templates/results-package RESULTS/optimization
mkdir -p RESULTS/optimization/data && cp DIR/rows/*.parquet RESULTS/optimization/data/
cat > RESULTS/publisher.config.json <<EOF
{"environments": [{"name": "results", "connections": [],
  "packages": [{"name": "optimization", "location": "./optimization"}]}]}
EOF
npx @malloy-publisher/server@latest --config RESULTS/publisher.config.json --root RESULTS \
    --watch-env results --init --host 127.0.0.1 --port 4100 --mcp-port 4140
```

Open `http://localhost:4100/environments/results/packages/optimization/`. To see later rows, copy the parquet files
again. A link to them does not work: the server reads only files inside the package.

## Where the rest is

`next` names the page to read at each step.

| When | Read |
|---|---|
| conducting a run, setting one up, working on speed | `reference/small-loop.md` |
| finding why an answer was wrong | `reference/diagnose.md` |
| making an edit | `reference/improve.md` |
| telling a person what a run found | `reference/reporting.md` |
| turning questions from a file, a document or the logs into a set | `reference/import.md` |
| what the judge is told | `reference/judge.md` |
| writing what counts as right for a question | `reference/writing-rubrics.md` |
| somebody asks whether a golden is right | `reference/checking-a-golden.md` |
| does search return the right fields, with no agent answering | `reference/search-check.md` |
| turning logged queries into the file a speed run times | `scripts/workload_from_logs.py`, its first lines |

## Related skills

- `skill:eval-transcript-review`: how agents behaved in transcripts, with no golden.
- The `malloy-analysis` skill: what the answering agent follows.
- The `malloy-materialization` skill: how a stored table is written.
