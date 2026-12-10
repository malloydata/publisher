<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Intro to Publisher: the FeederWatch tour

A hands-on tour of Publisher on real data: Project FeederWatch's winter bird counts at backyard
feeders across the US and Canada. You work only in Claude Code. You never edit a file or write
Malloy: you decide, and the agent does the work with Publisher's own skills, shows you what it
wrote, and tells you where to look.

The tour runs in steps. Each starts with one line you say to Claude Code. The agent ends each
step by offering the next one. Say "yes" to go on, or say the next line yourself.

The tour has two labs.

- **Lab 1, steps 1 to 5: your own model, built live.** You build a data app first, then see how it
  was built, ask it questions and decide who sees what. There is no answer key: your decisions are
  the model's decisions.
- **Lab 2, steps 6 and 7: the pre-built example.** Checking a model with an agent and making it
  fast take a long time and real money to run, so these steps switch to a finished example model
  and its recorded runs. Nothing runs live; you read what the runs found.

If you fall behind in Lab 1, the agent can load the finished example beside your package so you
can look at it. Your own package is never touched.

## Before you start

**Paste in a terminal:**

```bash
git clone https://github.com/malloydata/publisher ~/publisher-tour && cd ~/publisher-tour && git checkout jswir/feederwatch-example && claude
```

The clone goes to `~/publisher-tour` wherever you run it. Until the tour is merged, it lives on
the `jswir/feederwatch-example` branch; once merged, leave out the `git checkout`.

You need [Node.js 24](https://nodejs.org) (a version manager such as nvm is fine),
[Claude Code](https://claude.com/claude-code) and the
[DuckDB command-line tool](https://duckdb.org/docs/installation).

Claude Code asks two things when it starts:

- "Do you trust the files in this folder?" Yes.
- "New MCP server found in this project: malloy". Choose **Use this MCP server**. The default,
  "Continue without using this MCP server", leaves the tour without its Malloy tools.

## What the data is

Project FeederWatch volunteers count the birds that visit their feeders, from November to April,
across the US and Canada. Four words come up all the time:

- **Checklist:** one count, by one person at one site, over two days in a row.
- **Count:** on a checklist, the most birds of one species seen at once. "Birds counted" adds the
  counts up, so a bird that comes back on the next checklist is counted again.
- **Site:** the place the person counts, usually their yard. They describe it once a season:
  feeders, cats, how built-up it is.
- **Season:** one winter, November to April, named by the year it starts (2023 is the winter of
  2023-24).

## Step 1: "Run the intro to Publisher."

**Goal:** the data downloaded, your own package, and Publisher running with the Console and the
tour board open in your browser. No pre-made app or model is loaded.

The agent does all of this, and shows each command before it runs it:

- Checks ports 4000 and 4040 are free. If another program holds one, it names the program and
  its folder and stops. It never stops another program; you decide what to do.
- Downloads FeederWatch's May 2024 files from Cornell with `examples/feederwatch/scripts/fetch.sh`
  (about a minute).
- Scaffolds your package with Publisher's own scaffolder, in `examples/intro-to-publisher/work/`,
  which is never committed, and copies the data and the tour board into it:
  ```bash
  mkdir -p examples/intro-to-publisher/work && cd examples/intro-to-publisher/work
  npm create @malloy-publisher/malloy-package@latest feederwatch -- --data ../../feederwatch/data/observations.parquet
  cp ../../feederwatch/data/sites.parquet ../../feederwatch/data/species.parquet feederwatch/data/
  mkdir -p feederwatch/public && cp ../board/* feederwatch/public/
  ```
  It then adds `"modelPage": "viewer"` to `work/publisher.config.json`, so the Console shows
  each source as a page of its fields, descriptions and access rules rather than a query builder.
  The scaffolder also writes agent files into `work/` and prints advice about them; ignore it.
  Claude Code already has the repo's skills and Malloy connection from the clone's root.
- Starts Publisher as a Claude Code background task (`npm start` in `work/`, on Node 24), in
  watch mode, so every save that compiles is live. The agent reads the server's output itself.
- Opens the tour board at
  http://localhost:4000/environments/default/packages/feederwatch/board.html. Keep it beside
  Claude Code.

**You** do one thing: in Claude Code, run `/mcp`, select `malloy`, and choose **Reconnect**. The
connection was made before the server existed. The panel offers "Authenticate" first; that is not
it.

Skills: malloy-getting-started.

### The board

The board is a presenter the agent drives. Each time it points you at a page, the board shows
that Publisher page in a frame, under one line on why it matters, with the tour's steps in a
column beside it.

- **The steps**: each task, to do, now or done, as the agent goes. Under them, **Earlier** lists
  the pages shown before; click one to look again.
- **The checkpoint**: at the end of each step, and of each lab, a card above the page says what
  happened and why it matters.
- **Clicking around**: you can click inside the page. "Back to this step's page" returns to the
  page the agent showed, and "Open in new tab" opens what you are looking at in its own tab. The
  agent also gives every page's address in the chat.

A save that does not compile shows a red banner.

## If you're behind

The agent can load the finished reference model, `examples/feederwatch`, as a second package
named `feederwatch-reference`, beside yours. It overwrites nothing, loads in a second with its
data, and needs no restart and no reconnect. It runs this from the clone's root:

```bash
curl -s -X POST localhost:4000/api/v0/environments/default/packages \
  -H 'content-type: application/json' \
  -d "{\"name\":\"feederwatch-reference\",\"location\":\"$PWD/examples/feederwatch\"}"
```

Open it in the Console under the `feederwatch-reference` package. It is a finished example, not a
key: your definitions may differ, and that is fine. The agent can also do any part of a step for
you on your own model, and say what it did.

## Step 2: "Build me a data app on this data."

**Goal:** you are clicking your own app: an overview, then a state, then a species. Building a
real model and a real app takes the agent a while (a test run took about half an hour); it tells
you when the model is done and when the app is. The app's first load reads 11 million rows and
can take a minute; later loads are faster, and step 7 makes them fast.

- The agent profiles the data and builds a first model without stopping to ask. For each
  business choice the data raises, such as whether to keep rows FeederWatch has not validated, it
  takes the skills' recommended default and records it as a choice in that field's description.
- Then it builds a drill-down data app on the model and opens it. For ideas, see the reference
  app in `examples/feederwatch/public/`.

Skills: malloy-modeling and the skills it routes to, malloy-html-data-apps. Look at: your app, at
http://localhost:4000/environments/default/packages/feederwatch/, and your model in the Console
(the agent shows it on the board).

If you're behind: load the reference package and open its app,
http://localhost:4000/environments/default/packages/feederwatch-reference/.

## Step 3: "How was this built?"

**Goal:** you see what is behind the app.

- The board shows the Console's model page: each source your model
  publishes, the sources it joins in, and each field with its description. In your app, the ⓘ on
  any tile shows how that tile is made.
- The agent says, in a sentence, where its assumptions are written down: in each field's
  description, which the Console shows, and under "Open decisions" in `modeling-notes.md`. A
  definition is a decision, so ask it to change any of them.
- The Console shows fields, not code, so the agent shows you the few lines of Malloy that define
  one source and one measure, from your files, and says what each line does.
- Ask it anything about how it works.

Skills: malloy-modeling. Look at: the Console's model page, on the board, the
ⓘ on your app's tiles.

## Step 4: "Ask it things."

**Goal:** plain-language answers from your model.

- For ideas, see `examples/feederwatch/QUESTIONS.md`, or ask your own.
- The agent answers, states its assumptions, and says in one sentence what the query read and
  how Publisher answered it.
- When a question needs a measure or a view your model does not have yet, the agent adds it to
  the model and says so in a sentence. It shows up on the board.

Skills: malloy-analysis, malloy-phrase-detection, and malloy-model when a question needs a new
measure or view. This step needs the Malloy tools: if they are missing, reconnect `/mcp` first.

## Step 5: "Decide who sees what."

**Goal:** people see only what they should. Publish only what people should use, and hide the
raw sources and building blocks. Analysts see only their own state. Only coordinators see site
details.

- The agent proposes the rules, pointing at what your app shows, such as where participants
  live. **You decide**, with the question tool, including who the people are.
- It writes the rules and shows the lines with one sentence each.
- It shows the block: it asks for something hidden and tells you, in one sentence, that
  Publisher refused it. The Console's package page lists only what is published.
- Then open your app as different people, with its persona switcher. The same
  files show different rows, because access lives in the model. The agent shows a small table of
  who was allowed, filtered or refused.

Locally, the caller sends the givens that say who it is. In production, a gateway sets them from
the person's login.

Skills: malloy-model, its access-control section; malloy-html-data-apps for the app's persona
switcher. Look at: the Console's package page, your app, the board.

## Lab 2: switch to the pre-built example

**This lab is a recording.** The runs below happened on December 9, 2026, on the example model.
Nothing in this lab changes or reruns anything live: you read what the runs found.

Say "Switch to the example." (or "Check it with an agent." or "Make it fast.": either switches first). The agent loads two packages into your running Publisher, beside
yours, with no restart:

- `feederwatch-reference`: the finished example model, `examples/feederwatch`, and its own
  drill-down app (the command is under "If you're behind").
- `feederwatch-optimization`, in its own environment `recordings`: the recorded quality and speed
  runs over that model, and the optimization app that shows them. The agent runs, from the
  clone's root:

```bash
curl -s -X POST localhost:4000/api/v0/environments \
  -H 'content-type: application/json' -d '{"name":"recordings"}'
curl -s -X POST localhost:4000/api/v0/environments/recordings/packages \
  -H 'content-type: application/json' \
  -d "{\"name\":\"feederwatch-optimization\",\"location\":\"$PWD/examples/feederwatch-evals/recorded-run/feederwatch-optimization\"}"
```

It opens both apps in new tabs:

- the example's app: http://localhost:4000/environments/default/packages/feederwatch-reference/
- the optimization app:
  http://localhost:4000/environments/recordings/packages/feederwatch-optimization/index.html?target=feederwatch

What was recorded, and how, is in `examples/feederwatch-evals/recorded-run/README.md`. The agent links each page it talks about (the kept edit's page, the speed change's page with its build and each query before and after) and shows the code of each kept change in the chat.

## Step 6: "Check it with an agent."

**Goal:** see how Publisher measures whether an agent answers questions about a model correctly,
and how a change is kept only when it helps.

- An eval set of 40 questions with verified answers (`examples/feederwatch-evals/quality`) was
  asked of the example model by an agent, twice, and each answer scored.
- The loop diagnosed the misses, tried an edit to the model, and checked it again. An edit is kept
  only when it gains more questions than it loses.
- The agent walks you through the optimization app's Overview and Quality pages: the score, a
  question that was missed and why, and the edit it tried and what happened to it.
- It shows you the code: the flaw planted for the demo
  (`examples/feederwatch-evals/recorded-run/edits/quality-planted-flaw.diff`) and the edit the
  loop kept (`edits/quality-candidate-c2-kept.diff`), each a one-line change to a field's
  description. A better description is what made the agent answer correctly.

Skills: eval-report. Look at: the optimization app, Quality.

## Step 7: "Make it fast."

**Goal:** see how Publisher picks what to store so the slowest queries get fast.

- The recorded traffic is the queries real use sent the example model. The loop read it, found the
  slow ones, and proposed tables to store; a second run checked the stored tables against live.
- The agent walks you through the Latency page: which queries were slow, what it proposed to
  store, and what the check found.
- It shows you the code that was kept (`edits/latency-candidate-c1-confirmed.diff`): two
  annotations, `#(materialize)` on a source and `#(rollup)` on a measure, and one `import` line.
  No query and no app changed: Publisher serves the same questions from the stored tables. It says plainly when something was refused or not kept, and
  why.

Skills: malloy-materialization. Look at: the optimization app, Latency.

## Wrap up

Say "Review it and wrap up." The agent reviews your model, lists what you built and the page to
open for each, then stops the server. Your package stays in `work/` for next time. Ask "Publish
version 1.0" first if you want a frozen copy (malloy-publish).

## Credit

Project FeederWatch is operated by the Cornell Lab of Ornithology and Birds Canada, and its data
belongs to them and to the thousands of participants who collected it. See
`examples/feederwatch/README.md` for the citation.
