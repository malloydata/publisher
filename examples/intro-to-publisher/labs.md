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
- **Lab 2, step 6: a walkthrough.** We switch to a ready-made app and model, and walk through a
  real optimization we ran on it: an agent checked its answers and a change made them better, and
  stored tables made its slowest dashboard fast. It is a recording; nothing reruns live.

If you fall behind in Lab 1, the agent can load the finished example beside your package so you
can look at it. Your own package is never touched.

## Before you start

**Paste in a terminal:**

```bash
git clone --depth 1 https://github.com/malloydata/publisher ~/publisher-tour && cd ~/publisher-tour && claude
```

The clone goes to `~/publisher-tour` wherever you run it. `--depth 1` downloads only the latest version of the files, not the repository's
history, which is much faster.

You need [Claude Code](https://claude.com/claude-code). The agent checks for Node.js 24 and the
[DuckDB command-line tool](https://duckdb.org/docs/installation) and offers to install what is
missing.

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
  (about a minute), and the recorded optimization app Lab 2 shows with
  `examples/feederwatch-evals/scripts/fetch-recording.sh` (1.5 MB, a few seconds).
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

The board shows Publisher's own pages: a thin bar of the tour's steps across the top, and below
it the page the agent is pointing at, under one line on why it matters. The explanation is in the
chat. You can click around inside the page; "Back to this step's page" returns to the page the
agent showed, and "Open in new tab" opens what you are looking at in its own tab. The agent also
gives every page's address in the chat.

A save that does not compile shows a red banner, if it is still failing a few seconds later.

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

## Step 2: "Build me a data app on the FeederWatch bird data."

**Goal:** you are clicking your own app: an overview, then a state, then a species. Building a
real model and a real app takes the agent a while (usually 10 to 15 minutes); it tells
you when the model is done and when the app is. The app's first load reads 11 million rows and
can take a minute; later loads are faster.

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

- The agent proposes the usual setup, pointing at what your app shows, such as where
  participants live: analysts see only their state, coordinators see everything, nobody sees
  exact home locations. **You decide** with one question, or choose "Let me choose" to set each
  part.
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

## Step 6 (Lab 2): "Walk through a real optimization."

**Goal:** see how Publisher makes a model's answers better and its queries faster, on a real run.

In Lab 2 we switch to a ready-made app and model, and walk through a real optimization we ran on
it. It is a recording, made on December 9, 2026: nothing in it reruns live, and nothing changes
your own package. Running it live takes a long time and real money, which is why it is recorded.

The agent loads two packages into your running Publisher, beside yours, with no restart:

- `feederwatch-reference`: the finished example model, `examples/feederwatch`, and its own
  drill-down app (the command is under "If you're behind").
- `feederwatch-optimization`, in its own environment `recordings`: the recorded runs and the
  optimization app that shows them. The agent runs, from the clone's root:

```bash
examples/feederwatch-evals/scripts/fetch-recording.sh   # does nothing if Step 1 already fetched it
curl -s -X POST localhost:4000/api/v0/environments \
  -H 'content-type: application/json' -d '{"name":"recordings"}'
curl -s -X POST localhost:4000/api/v0/environments/recordings/packages \
  -H 'content-type: application/json' \
  -d "{\"name\":\"feederwatch-optimization\",\"location\":\"$PWD/examples/feederwatch-evals/recorded-run/feederwatch-optimization\"}"
```

Then it walks you through three stops, on the board:

1. **Quality.** How a question is answered, scored and improved (http://localhost:4000/environments/recordings/packages/feederwatch-optimization/index.html?target=feederwatch#/life-of-a-question), the
   score before and after on the Overview, and the one change that was kept, with its code: a
   better field description.
2. **Speed.** How a stored table makes a query fast (http://localhost:4000/environments/recordings/packages/feederwatch-optimization/index.html?target=feederwatch#/life-of-a-stored-table), then the
   Latency page: a ten-tile dashboard over every FeederWatch season since 1988-89 went from about
   half a minute to under two seconds, with every answer unchanged. Its code is
   `examples/feederwatch-evals/latency/slow-to-fast.diff`: a few annotations that tell Publisher
   what to store.
3. **The record.** Each run's page in the app. In real use, each kept change would be a pull
   request a person reviews.

What was recorded, and how, is in `examples/feederwatch-evals/README.md`.

Skills: eval-report, malloy-materialization. Look at: the optimization app.

## Wrap up

Say "Review it and wrap up." The agent reviews your model, lists what you built and the page to
open for each, and leaves the server running so the links work, saying how to stop it and how to
start it again (`npm start` in `examples/intro-to-publisher/work/`). Your package stays in `work/`
for next time. Ask "Publish
version 1.0" first if you want a frozen copy (malloy-publish).

## Credit

Project FeederWatch is operated by the Cornell Lab of Ornithology and Birds Canada, and its data
belongs to them and to the thousands of participants who collected it. See
`examples/feederwatch/README.md` for the citation.
