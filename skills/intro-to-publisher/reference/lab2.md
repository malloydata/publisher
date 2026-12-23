<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Step 7 (Lab 2), part by part

Lab 2 shows a recording of one optimization run on the finished FeederWatch model, in the
optimization app. The app has its own guide: bubbles on its own pages that walk the person
through one real example, with **Back**, **Next** and **End**. Your job is to set each guide up,
tell the person what it is in a line, and answer what they ask. Do not narrate the pages beside
the guide.

What follows is intent, not a script: say what each part names, in your own words.

The app's address, called APP below:
http://localhost:4000/environments/recordings/packages/feederwatch-optimization/index.html?target=feederwatch

A guide starts from the address: add `&guide=quality` or `&guide=latency` to the query string,
before the `#`. Each part writes `"current": "optimization"` and the six Lab 1 ids in `done`.

## 7a. Open

Start with the header line, **Step 7 of 7 · Walk through a real optimization**. Then link back
to Lab 1 in one or two sentences, for instance: you published a model, and people and agents ask
it questions (step 4 showed one). Over time you want those answers right, and fast. A loop does
that work, but it takes a while and costs money to run, so this is a recording of one run on a
finished FeederWatch model. Nothing in it reruns live.

Then load the two packages, showing each command before you run it, and check that each answered
200:

- `feederwatch-reference`, the finished model: the command under "If you're behind" in `labs.md`.
- The recording: the commands under "Step 7" in `labs.md`. The first fetches it if step 1 did not.

Before you show the app, read its How it works page once with a headless check (SKILL.md,
"Checking a page yourself"), so your list names its buttons as the page shows them, and so you
know whether it has a **Show me around** control.

- `show.url`: APP followed by `#/`, the How it works page.
- Say, briefly: the page shows two loops. One makes answers right, one makes queries fast. Name
  each in a few words, from the page.
- The list: one or two things to read on the page, then "In Claude Code, type *done*."

## 7b. Quality: one question, from wrong to right

- `show.url`: APP with `&guide=quality` before the `#`, for instance
  `…/index.html?target=feederwatch&guide=quality#/overview`.
- Say in a line: the app now walks you through one real question that the agent got wrong at
  first and right at the end, and the change to the model in between.
- The list:
  1. In Publisher, follow the bubbles. Click **Next** in each.
  2. Ask me anything about a page as you go.
  3. In Claude Code, type *done* when the bubbles end.

Then wait. If the person asks what a page means, answer from what that page shows: read it
headless, or ask what they see. If they ask about a change to the model, quote its few key lines
in the chat, from `examples/feederwatch-evals/recorded-run/edits/`, with one sentence on what
they do. Never send the person to the file.

## 7c. Latency: one slow query, made fast

- `show.url`: APP with `&guide=latency` before the `#`.
- Say in a line: this run used a bigger dataset than the person's, every FeederWatch season since
  1988-89, behind a dashboard of ten charts. The app walks through one slow query and the change
  that made it fast. Publisher stored some results as tables and answered later queries from them.
- The same list as 7b. The same rules: answer from the page. When the person asks about the
  change, quote the key lines of `examples/feederwatch-evals/latency/slow-to-fast.diff` in the
  chat, with one sentence on what they do.

Never run `fetch.sh --all` or load the slow and fast packages unless the person asks.

## 7d. Close

- `show.url`: APP followed by `#/overview`.
- Read the Overview headless first. Say in one line what changed overall: how many answers were
  right at the latest check and at the one it is compared with, and the typical query time before and after,
  in the page's own words and numbers. Add one line: in real use, each kept change is a pull
  request a person reviews.
- This is the step's checkpoint (SKILL.md): offer "Review it and wrap up." with the question tool.
  At the wrap-up, the tour ends as SKILL.md says, on the tour bar's **All steps** page.

## If the app has no guide

An older recording has no **Show me around** control, and `&guide=` does nothing. Then walk the
pages briefly instead, one message each, each ending on its list and "In Claude Code, type
*done*.": the Overview (`#/overview`), then Quality (`#/quality`), then Latency (`#/latency`).
On each, say what the page shows in two or three lines, read from the page.

## Rules for the whole lab

- Tell one story per guide. Leave out older runs, voided tries and anything else in the app
  unless the person asks. If a change was not kept, say why in one sentence, in the app's words.
- Every number comes from the app's pages. Never quote one from memory or from this file.
- Never run an evaluation or an optimization loop, and never apply a change to the person's own
  package.
