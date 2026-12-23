<!-- Where runs live, why not in git, how a team shares them through a store, and how to load them into a warehouse. Read before keeping or publishing a run. -->

# Sharing runs

The set lives in git, beside the package. Runs never do: a run is 100 to 300
KB per case, and nothing in git reads it back.

- **On your machine**, a run stays in the set's workdir
  (`~/.malloy-eval/<set>-<hash>/runs/<label>/` unless `eval.toml` sets
  `[paths] workdir`). `eval.py runs --set <set>` lists them,
  `eval.py versions --set <set>` shows how each package version scored, and
  `eval.py history --set <set>` builds both as a page.
- **For a team**, a store (below).
- **In git**, a checkpoint commit names the run's id (`eval.py accept` prints
  it), and `RESULTS.md` (`skill:eval-report`) names the runs it reports.

## The store

One section of `eval.toml`. Leave it out and nothing is shared.

```toml
[store]
path = "/Volumes/team/evals"     # a shared drive, a synced folder, a mounted bucket
```

or three commands the shell runs, with `{run}`, `{run_id}`, `{dest}` and
`{set}` filled in:

```toml
[store]
push = "aws s3 sync {run} s3://team-evals/{set}/runs/{run_id}"
pull = "aws s3 sync s3://team-evals/{set}/runs/{run_id} {dest}"
list = "aws s3 ls s3://team-evals/{set}/runs/ | awk '{{print $2}}' | tr -d /"
```

Double a brace that is part of the command, like awk's. `list` prints one run
id per line. Without it, `pull` with no `--label`, `runs --store` and
`--baseline record` use only the runs already here, and `push` refuses.

`push` runs `list` first: the same run under a listed name does nothing, a
different one is refused. Two machines pushing one name at once can both pass;
only a push command that refuses to overwrite closes that.

```bash
eval.py push --set <set> --label tip-01     # share one run
eval.py pull --set <set>                    # every shared run missing here
eval.py runs --set <set> --store            # what the store holds
```

`eval.py runs`, `versions` and `history` pull from the store first. The store
holds the run directory itself (`run.json`, `events.jsonl`, the transcripts),
byte for byte.

- **A run is shared whole, once, and never changes after.**
- **Records share themselves.** With a store set, a full answer run of the
  main line, and a query replay of all its stored queries whose rows held,
  push when they finish. A slice, an experiment, a partial run, a
  workload-file replay, or a replay whose rows changed stays local unless run
  with `--share` or pushed by hand, and `--baseline record` never names one.
- **`--baseline record` reaches the store.** It pulls what you lack, then
  takes the newest full main-line run.
- **Never in the model's repository.** `check` refuses a store inside it.
- **The store holds the golden**, so the agent under test must never read it.
  How the answerer is kept from goldens is "Who reads which golden" in
  `workflows/concepts.md`. A run package or the history page registers on the
  truth server, never on the model server.

## Tables for a warehouse

```bash
python3 skills/eval-loop/scripts/eval.py export --set <set> --label baseline-01
```

This writes eight CSV files and a `manifest.json` into `<run>/export/`. Every
row carries `run_id`.

| table | one row per | holds |
|---|---|---|
| `eval_runs` | run | the pins (package version, set version and sha, slice, judge, models) and the headline score |
| `eval_attempts` | attempt | verdict, `golden_revision`, `question_sha`, tags, split, cost, retrieval scores for a replay |
| `eval_events` | ledger event | the event itself, as JSON text: the line as `events.jsonl` holds it |
| `eval_transcripts` | attempt | the answerer transcript, the answer, and the judge's write-up, as text |
| `eval_cases` | case | the set as it was run, keyed by `dataset_sha`: question, tags, split, golden |
| `eval_query_timings` | query, in a query replay | median and max time, where it was served from, the rows' hash; empty for any other run |
| `eval_files` | other text file of the run's record | `path` inside the run and `text`: a replay's `summary.json` and `results.jsonl`, the diagnosis and each case's write-up, the coverage report, the model snapshot, an improve cluster's patch |
| `eval_improve_attempts` | edit an improve routine tried after the run | what the edit changed, kept, dropped, undecided or skipped and why, its effect on the target cases, the lesson, cost, the branch, the candidate runs; the routine's record and the `attempts.jsonl` line as text. Empty when no improve routine followed the run |

`manifest.json` names each file and its table name (`eval_attempts__<run
id>`). The export refuses a set whose `datasetSha` differs from the run's:
check out the set's commit first. A run recorded before the way sets are
hashed changed cannot be exported: start a new run of the set and export that
one. `eval_improve_attempts` is read from
`<workdir>/routines/` and `attempts.jsonl`, so export an improve run on the
machine that ran it; `import-run` does not read it.

The files are CSV so a loader reads an all-null column as text, which unions
across runs. A loader that cannot merge into a keyed table loads each run as
its own tables; read them together by name. In DuckDB:

```sql
SELECT run_id, qid, verdict, TRY_CAST(passed AS BOOLEAN) AS passed FROM (
  SELECT * FROM eval_attempts__baseline_01
  UNION ALL BY NAME
  SELECT * FROM eval_attempts__baseline_02)
```

Not `query_table(...)`: Publisher refuses it in a model's SQL. A host may ship
a skill that uploads for its own storage: look for one first.

### The summary, for a place the agent under test can read

`eval.py export --summary --set <set> --label <run>` writes
`eval_summary.csv` into `<run>/export-summary/`: the run's `eval_runs` row
without `run_json` and case ids, plus the pass rate per split, the diagnosis
cost and the weighted query time. It names no case and holds no question,
golden, answer or query, so it may be loaded where the answerer can read. It
cannot be imported back.

For a trend over many runs, write every run's summary into one file and load
it over the last one:

```bash
eval.py export --summary --all --set <set>     # <workdir>/export-summary/eval_summary.csv
```

One row per run, oldest first, table name `eval_summary`. Experiment runs are
left out and named.

## Reading a run back from the tables

```bash
eval.py import-run --set <set> --from <dir>
```

`<dir>` holds one run's tables: the CSV files export wrote, or a query's rows
as `<table>.json` (a list of row objects) or `<table>.jsonl`. Select every
column, and select `run_json`, `event` and `text` as text (a cast changes the
bytes). `eval_runs` and `eval_events` are needed; `eval_files` brings back a
replay's results and the diagnosis, and `eval_transcripts` each transcript,
answer and judge write-up. When the files hold several runs, name one with
`--run-id`.

The run is written to `<workdir>/runs/<run id>`, where `accept`, `versions`,
`history` and `--baseline record` read it. Text files come back byte for byte.
A replay's `rows/`, voided attempts and non-text files are not carried. A run
already here with the same record is left alone; a different one under the
same name is refused. To compare tonight's run with last night's from a
warehouse: import the newest record, then `--baseline record`.
