---
"@malloy-publisher/server": patch
---

Eval skills: the optimize workflows run on a laptop, the acceptance check pools its runs, and a gap in the data is a scored refusal

**[change] The keep rule: an edit is kept when its targets pass more often.** `eval.py accept` and `R decide` pool every run on each side. Each target needs 3 tries a side (5 when it is the edit's only target), and the edit is kept when the targets' pooled pass rate rises. A question that passed every baseline try is a regression when it fails 2 or more candidate tries. Two exit codes: 4 when more runs are needed (the result names the cases to rerun), and 5 for inconclusive, which is not a rejection. This replaces the one-sided Fisher test, which needed targets never to fail. **What to do:** a script that reads `accept`'s exit code should treat 4 and 5 as "not kept yet", not as an error.

**[change] Judge rules.** When the question names no tie-break, any order consistent with a tie is a `match`. A question about something the data does not hold (a period after its last one) can have a `kind: unanswerable` key: saying the data does not cover it passes, and a figure for it fails (`eval-judge` `reference/refusal.md` rule 11).

**[feature] `diagnose.py --both-arms`** diagnoses both runs of a baseline: the dev cases that failed only in the other run, and those that were `near_match` in both. What diagnose writes for the conductor has every golden value of the cases it names replaced with `[golden]`.

**[feature] The optimize workflows ship with `eval-loop`, and run on a laptop.** `skills/eval-loop/workflows/` holds `concepts.md` and the workflows (measure and improve quality, measure and improve latency, review a set, sample the logs, rebuild the history app), with `record.py`, which records each step's rows, and the history app over them. `reference/optimizing-locally.md` runs them with two local Publishers and no host. Where rows go is the set's `eval.toml` `[storage]`: `local` files inside the `optimization` history package (read by the app with no rebuild), a `command` loader a host gives you, or `manual`. With none set, the conductor asks which you want. An improve loop on a laptop refuses to start unless the model server watches the target. **What to do:** nothing, unless you run the workflows: then add `[storage]`, or answer when asked.

**[feature] The history app shows what each run did.** Each answer's transcript, every replayed query beside its base (only queries both sides answered are compared), the builds a hosted package ran during a replay, and the tables a candidate built. Under hosted serving, a latency option is an `#(extract)`.

**[change] The conductor reads the working set; only held-out keys are hidden.** An improve loop's conductor may read the keys, rubrics, answers and truth package of the `dev` questions, so it can fix them. The keys of `holdout` and `test` questions move to `<set>/held-out/`, which the scoring scripts read and the key audit guards: opening it voids the run's candidates. The audit no longer scans the conductor's transcript for key text. `topic_map.py` shows which held-out topics the dev questions cover. **What to do:** nothing; a set is sealed the first time a script writes it.

**[change] The storefront example's two eval optimizers are now skill sets and workflows** (`quality-nightly-run`, `quality-nightly-improve`, `latency-cost-nightly-run`, `latency-cost-nightly-improve`), since package agents are gone. Their schedules are dropped: nothing runs a workflow on a schedule.
