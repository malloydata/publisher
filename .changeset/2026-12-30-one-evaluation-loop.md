---
"@malloy-publisher/skills": patch
"@malloy-publisher/server": patch
---

One evaluation loop and one skill for it

- `eval-loop` is now the only skill of the evaluation loop. `eval-answer`, `eval-judge`, `eval-diagnose`, `eval-improve`, `eval-import` and `eval-report` are gone: what still holds is in its `reference/` pages, and `next` names the page to read at each step. `eval-transcript-review` stays a skill of its own.
- The older loop is removed, with `eval.py`, `run_baseline.py`, `verify_goldens.py`, `serve.py`, the improve and sample-logs workflows and the history app. **What to do:** run `loop.py next`, as `eval-loop` describes. Runs of the older loop are not read.
- Gone without a replacement: an improve run with one command and no agent, scripts that verify or repair goldens, measuring how often the judge is right, testing a dashboard with many users at once, trying table options outside a run, exporting and importing runs, agents other than Claude Code, and the check of how many questions a model could answer.
- `reference/checking-a-golden.md` says how to check a golden when somebody asks. The agent may look at raw tables, writes a report, and a person decides.
- `reconcile_jobs.py` checks a speed run's costs against BigQuery's own job log, with `--loop` and `--run`. `review_transcripts.py` reads a run of the loop the same way.
- The `storefront` example no longer declares the `quality-optimizer` and `latency-cost-optimizer` skill sets or their four workflows, and `storefront-tour-truth` is gone.
