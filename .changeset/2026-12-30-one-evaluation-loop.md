---
"@malloy-publisher/skills": patch
"@malloy-publisher/server": patch
---

One evaluation loop and one skill for it

- `eval-loop` is now the only skill of the evaluation loop. `eval-answer`, `eval-judge`, `eval-diagnose`, `eval-improve`, `eval-import` and `eval-report` are gone: what still holds is in its `reference/` pages, and `next` names the page to read at each step. `eval-transcript-review` stays a skill of its own.
- The older loop is removed, with `eval.py`, `run_baseline.py`, `verify_goldens.py`, `serve.py`, the improve and sample-logs workflows and the history app. **What to do:** run `loop.py next`, as `eval-loop` describes. Runs of the older loop are not read.
- Gone without a replacement: an improve run with one command and no agent, scripts that verify or repair goldens, measuring how often the judge is right, testing a dashboard with many users at once, trying table options outside a run, exporting and importing runs, and agents other than Claude Code.
- A package has one set. `import-set` retires the questions the file no longer holds, and earlier runs still show them.
- `workload_from_logs.py` leaves out the queries the loop itself marked: its timed queries and its row counts.
- `reference/checking-a-golden.md` says how to check a golden when somebody asks. The agent may look at raw tables, writes a report, and a person decides.
- `reconcile_jobs.py` checks a speed run's costs against BigQuery's own job log, with `--loop` and `--run`. `review_transcripts.py` reads a run of the loop the same way.
- The `storefront` example no longer declares the `quality-optimizer` and `latency-cost-optimizer` skill sets or their four workflows, and `storefront-tour-truth` is gone.
- A run says how many goldens the model answers alone, how many need logic in their query, how many give another value and how many have no query that runs. The Set page shows the same counts.
- A field that no agent searched for is reported as a gap in the search guidance, and no longer as something to mend in the model. `malloy-phrase-detection` says at its start to search for the count or total a question asks for.
- Edits that made search find more now stay when the answers stayed the same. They are taken out, together, only when the answers got worse. An edit of the answer stage still has to make more answers right.
- A dropped search edit leaves its question open for another one, until three in a row are not kept.
- When an edit waits for a person, the end of the run and the results page say how to put it in the files, in a commit of its own, so that undoing it leaves the kept edits. The page also holds it as a file.
- The loop needs Claude Code 2.1.295 or newer, and names the `claude` it found when that one is too old.
