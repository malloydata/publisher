---
"@malloy-publisher/skills": patch
---

A new skill, intro-to-publisher, runs a guided tour of Publisher, and the eval loop gains the runs and app it shows

- **intro-to-publisher.** Start Claude Code in a clone of this repository and say "run the intro
  to Publisher". On Project FeederWatch bird counts, an agent builds a data app from scratch, then
  shows how it was built, answers questions, and sets who sees what (Lab 1). Lab 2 walks through a
  real optimization recorded on the example model: an agent checked its answers and a kept change
  made them better, and stored tables made a slow dashboard fast. The agent starts Publisher, shows
  each page on a board beside Claude Code and writes every change; the person decides. The steps
  are in `examples/intro-to-publisher/labs.md`.
- **malloy-modeling.** `modeling-notes.md` opens with a short "Worth your eyes" list, each note
  typed as a Finding, Decision, Assumption, Added or Open question.
- **malloy-model.** A share of a total uses `all()` in a view or query, never a given or a
  source-level measure: `reference/share-of-total.md`.
- **eval-loop.** The history app leads each page with a before-and-after chart, explains how a
  question is scored and how a stored table works, lists every run, and shows each change's diff
  and what it built. A key the judge doubts only with an edit no longer vetoes an edit that helps
  even counting that question as lost. The latency loop can store slow ad hoc queries, forecasts
  refusals before building, and checks a change by replaying it against the base on the same
  server. `eval.py optimize` runs the improve-quality workflow unattended.
