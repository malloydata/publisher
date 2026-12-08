---
"@malloy-publisher/server": patch
---

Eval skills: the optimize workflows run on a laptop, the acceptance check pools its runs, and a gap in the data is a scored refusal

**[change] `eval.py accept` pools every run on each side and can ask for more runs.** Every baseline run (`--baseline`, now repeatable, plus the second run it finds by itself) is one side and every candidate run the other. An edit fixes its targets when they never fail on the candidate and a one-sided Fisher exact test on the failure counts gives p <= 0.05. A case that passed in every baseline run is a regression when it fails two or more candidate attempts; failing once, it is rerun. Two new exit codes: 4 when more runs are needed (the result names the cases to rerun), and 5 for inconclusive, after `--final`, which is not a rejection. A judge's doubt about a golden no longer halts the check when a candidate run matched that golden. `failedAnotherWay` is gone. **What to do:** a script that reads `accept`'s exit code should treat 4 and 5 as "not kept yet", not as an error.

**[change] Judge rules.** When the question names no tie-break, any order consistent with a tie is a `match`. A question about something the data does not hold (a period after its last one) can have a `kind: unanswerable` key: saying the data does not cover it passes, and a figure for it fails (`eval-judge` `reference/refusal.md` rule 11).

**[feature] `diagnose.py --both-arms`** diagnoses both runs of a baseline: the dev cases that failed only in the other run, and those that were `near_match` in both. What diagnose writes for the conductor has every golden value of the cases it names replaced with `[golden]`.

**[feature] The optimize workflows ship with `eval-loop`, and run on a laptop.** `skills/eval-loop/workflows/` holds `concepts.md` and the workflows (measure and improve quality, measure and improve latency, review a set, sample the logs, rebuild the history app), with `record.py`, which records each step's rows, and the history app over them. `reference/optimizing-locally.md` runs them with two local Publishers and no host. Where rows go is the set's `eval.toml` `[storage]`: `local` files inside the `optimization` history package (read by the app with no rebuild), a `command` loader a host gives you, or `manual`. With none set, the conductor asks which you want. An improve loop on a laptop refuses to start unless the model server watches the target. **What to do:** nothing, unless you run the workflows: then add `[storage]`, or answer when asked.

**[feature] The history app shows what each run did.** Each answer's transcript, every replayed query beside its base (only queries both sides answered are compared), the builds a hosted package ran during a replay, and the tables a candidate built. Under hosted serving, a latency option is an `#(extract)`.

**[change] The storefront example's two eval optimizers are now skill sets and workflows** (`quality-nightly-run`, `quality-nightly-improve`, `latency-cost-nightly-run`, `latency-cost-nightly-improve`), since package agents are gone. Their schedules are dropped: nothing runs a workflow on a schedule.
