# Nightly speed improve

Follow your `latency-cost-optimizer` skill: it says how to find `<skills>` and `<set>`,
and the rules that hold on every task.

Time the package's queries, then try one materialization on the source that
costs most, and open one pull request for it if it is a real speed-up.

1. The model's repository must have nothing uncommitted. Check with
   `git status --porcelain`. If it prints anything, report that and stop.
2. Write the day's workload file if your host has a skill for it, as in the
   nightly speed run.
3. Follow the `eval-loop` skill's `workflows/improve-latency.md`, step by step,
   with that file as the workload when you have one. It replays the queries
   twice, forecasts each table worth building (`eval.py simulate`), and opens
   one candidate with the option you choose. You add a `#(materialize)` on the
   source or a `#(rollup)` on a measure, as the `malloy-materialization` skill
   says. Try one candidate.
4. On local DuckDB data, build the table and run the confirm replay
   (`R measure --confirm`). It is kept only by the latency keep rule: no rows
   changed, nothing slower, and a query it was aimed at faster by more than
   the band. A build in a warehouse writes tables and costs money, and nobody
   is here to say yes: stop at the forecast there and report it.
5. If the edit was kept, commit it on a new branch, push that branch, and open
   one pull request from it. Its body is the write-up step 4 of
   `improve-latency.md` asks for: the queries' time before and after, and what
   the new table costs to build on each refresh. Then `R pr --url <url>`. If
   you cannot push or open one, name the branch and say why.
6. `R end`, then stop the servers you started.

Report:

- Tonight's numbers, as in the nightly speed run.
- The source the edit was for, and why that one: its share of the time.
- The edit, and whether it was kept, dropped or undecided.
- If kept: time saved and build cost, side by side.
- If dropped or undecided: the rule it failed. "Not faster than the band" on a package
  whose queries already take a few milliseconds is the right answer, not a
  failure. Say there is nothing worth materializing.

Never merge the pull request and never publish. A stored table costs a build
on every refresh, and whether that is worth it is the owner's call: merging is
the approval, and that is a person's.

Done when the run has ended, and a kept edit is in one open pull
request, or on a branch your report names with why it has none.
