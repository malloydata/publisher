<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Intro to Publisher: the FeederWatch tour

A hands-on tour of Publisher on real data: Project FeederWatch's winter bird counts at backyard
feeders across the US and Canada. You work only in Claude Code. You never edit a file or write
code. You make the decisions. The agent does the work, shows you what it wrote, and tells you
where to look.

The tour runs in steps. Each starts with one line you say to Claude Code. The agent ends each
step by offering the next one. Say "yes" to go on, or say the next line yourself.

The tour has two labs.

- **Lab 1, steps 1 to 5: your own model, built live.** The agent builds a data app on the data.
  Then you see how it was built, ask it questions and decide who sees what. There is no single
  right model to match. The model follows your choices.
- **Lab 2, step 6: a walkthrough.** You look at a finished app and model, and at a recording of
  how we improved them. An agent answered test questions against the model, and one change made
  more of its answers right. Then Publisher saved the results of slow queries as tables, which
  made the slowest dashboard fast. Nothing reruns live.

If you fall behind in Lab 1, the agent can load a finished copy beside yours so you can look at
it. It never changes your own work.

## Words you will see

- **Publisher:** a server that answers questions about data, for apps and for agents like
  Claude Code. In this tour it runs on your laptop.
- **Malloy:** the language the agent writes to describe the data. You never write it.
- **Model:** the Malloy files that describe the data: what each column means and how to compute
  totals from it.
- **Source:** one table as the model describes it, such as a table with one row per checklist.
- **Field:** a column of a source. A **measure** is a field computed over many rows, such as a
  total or a count. A **view** is a saved query on a source.
- **Package:** a folder Publisher serves: a model, its data and any apps.
- **Environment:** a named group of packages. Yours is `default`.
- **Console:** Publisher's own web pages, at http://localhost:4000.
- **Data app:** a web page in your package that shows charts and tables from the model.
- **Board:** a page in your browser where the agent shows you the Publisher page that matters
  for each step.
- **Skill:** a written guide the agent follows for one kind of task. Each step lists the ones it
  uses.
- **MCP:** how Claude Code connects to Publisher. Through it the agent gets its Malloy tools.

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
  "Continue without using this MCP server", leaves the agent without its Malloy tools.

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

**Goal:** the data is downloaded, you have your own package, and Publisher is running. The
Console and the board are open in your browser. Nothing ready-made is loaded.

The agent does all of this, and shows each command before it runs it:

- Checks ports 4000 and 4040 are free. If another program holds one, it names the program and
  its folder and stops. It never stops another program; you decide what to do.
- Downloads FeederWatch's May 2024 files from Cornell with `examples/feederwatch/scripts/fetch.sh`
  (about a minute). It also downloads the recording Lab 2 shows, with
  `examples/feederwatch-evals/scripts/fetch-recording.sh` (1.5 MB, a few seconds).
- Creates your package's starting files with Publisher's package generator, in
  `examples/intro-to-publisher/work/`, which is never committed. Then it copies the data and the
  board into it:
  ```bash
  mkdir -p examples/intro-to-publisher/work && cd examples/intro-to-publisher/work
  npm create @malloy-publisher/malloy-package@latest feederwatch -- --data ../../feederwatch/data/observations.parquet
  cp ../../feederwatch/data/sites.parquet ../../feederwatch/data/species.parquet feederwatch/data/
  mkdir -p feederwatch/public && cp ../board/* feederwatch/public/
  ```
  It then adds `"modelPage": "viewer"` to `work/publisher.config.json`. With it, the Console
  shows each source as a page that lists its fields, their descriptions and its access rules.
  Without it, the Console shows a query builder.
  The generator also writes files for an agent into `work/` and prints advice about them. Ignore
  it: Claude Code already has the skills and the Malloy connection from the clone's root.
- Starts Publisher in the background (`npm start` in `work/`, on Node 24). It runs in watch mode:
  each time the agent saves the model, Publisher reads it again, so the change shows within
  seconds. A save with an error is skipped. The agent reads the server's output itself.
- Opens the board at
  http://localhost:4000/environments/default/packages/feederwatch/board.html. Keep it beside
  Claude Code.

**You** do one thing: in Claude Code, run `/mcp`, select `malloy`, and choose **Reconnect**.
Claude Code tried to connect before Publisher was running, so it has to connect again. Ignore
"Authenticate", which the panel lists first.

Skills: malloy-getting-started.

### The board

Across the top of the board is a bar of the tour's steps. Below it is the Publisher page the
agent is showing you, under one line on why it matters. The full explanation is in the chat.

You can click around inside the page. "Back to this step's page" returns to the page the agent
showed. "Open in new tab" opens what you are looking at in its own tab. The agent also gives
every page's address in the chat.

If a save of the model has an error that is still there a few seconds later, the board shows a
red banner.

## If you're behind

The agent can load a finished model, `examples/feederwatch`, as a second package named
`feederwatch-reference`, beside yours. It changes nothing of yours. It loads in a second, with
its data, and needs no restart and no reconnect. The agent runs this from the clone's root:

```bash
curl -s -X POST localhost:4000/api/v0/environments/default/packages \
  -H 'content-type: application/json' \
  -d "{\"name\":\"feederwatch-reference\",\"location\":\"$PWD/examples/feederwatch\"}"
```

Open it in the Console under the `feederwatch-reference` package. It is one finished example,
not the right answer. Your definitions may differ, and that is fine. The agent can also do any
part of a step for you on your own model, and tell you what it did.

## Step 2: "Build me a data app on the FeederWatch bird data."

**Goal:** you click through your own app: a summary page, then one state, then one species.
Building a real model and a real app takes the agent 10 to 15 minutes. It tells you when the
model is done and when the app is. The app's first load reads 11 million rows and can take a
minute. Later loads are faster.

- The agent looks through the data and builds a first model without stopping to ask. The data
  raises choices, such as whether to keep counts FeederWatch's reviewers have not yet checked.
  For each choice, the agent takes the default its skills recommend. It writes the choice into
  the description of the field it affects.
- Then it builds a data app on the model and opens it. You click a row to see more detail. For
  ideas, it can look at the finished app in `examples/feederwatch/public/`.

Skills: malloy-modeling and the skills it routes to, malloy-html-data-apps. Look at: your app, at
http://localhost:4000/environments/default/packages/feederwatch/, and your model in the Console
(the agent shows it on the board).

If you're behind: load the reference package and open its app,
http://localhost:4000/environments/default/packages/feederwatch-reference/.

## Step 3: "How was this built?"

**Goal:** you see what is behind the app.

- The board shows the Console's model page. It lists each source your model offers, the other
  sources it joins to, and each field with its description. In your app, the ⓘ on any chart or
  table shows how it is made.
- The agent tells you where it wrote down its assumptions: in each field's description, which
  the Console shows, and under "Open decisions" in `modeling-notes.md`. Each definition is a
  choice. Ask the agent to change any you disagree with.
- The Console shows fields, not code. So the agent shows you the few lines of Malloy that define
  one source and one measure, from your files, and says what each line does.
- Ask it anything about how it works.

Skills: malloy-modeling. Look at: the Console's model page, on the board, the
ⓘ on your app's tiles.

## Step 4: "Ask it things."

**Goal:** plain-language answers from your model.

- For ideas, see `examples/feederwatch/QUESTIONS.md`, or ask your own.
- The agent answers and states its assumptions. It also says which source and measures the
  query used, and whether Publisher ran it on the raw data or read a table it saved earlier.
- When a question needs a measure or a view your model does not have yet, the agent adds it to
  the model and tells you. You see it on the board.

Skills: malloy-analysis, malloy-phrase-detection, and malloy-model when a question needs a new
measure or view. This step needs the Malloy tools: if they are missing, reconnect `/mcp` first.

## Step 5: "Decide who sees what."

**Goal:** each person sees only what they should. Picture two kinds of people: analysts, who
each work on one state, and coordinators, who run the project.

- The model offers only the sources people should use. It hides the raw tables and the pieces
  it builds from them.
- An analyst sees only rows from their own state.
- Only a coordinator sees details about each counting site.

The steps:

- The agent proposes the usual setup, based on what your app shows, such as where participants
  live. Analysts see only their state, coordinators see everything, and nobody sees a
  participant's exact home location. **You decide** with one question. Choose "Let me choose" to
  set each part yourself.
- The agent writes the rules and shows you each line with one sentence on what it does.
- It tests a rule: it asks for something hidden, and tells you that Publisher refused. The
  Console's package page lists only what the model offers.
- Then you open your app as different people. A "Viewing as" menu in the app picks who you are.
  The app is the same for everyone. The rows differ because the rules are in the model, not in
  the app. The agent shows a small table: who saw everything, who saw only some rows, and who
  was refused.

Publisher logs no one in. Instead, each request says who it is for, for example "analyst, New
York". Publisher calls these values givens. On your laptop, the app's "Viewing as" menu fills
them in, so anyone can pick anyone. That shows how the rules behave. It does not lock anything.
In a real deployment, the login system in front of Publisher fills them in from the person's
account, and the person cannot change them.

Skills: malloy-model, its access-control section; malloy-html-data-apps for the app's "Viewing
as" menu. Look at: the Console's package page, your app, the board.

## Step 6 (Lab 2): "Walk through a real optimization."

**Goal:** see, on a real run, how an agent working with Publisher made a model's answers more
often right and its queries faster.

In Lab 2 we switch to a finished app and model, and walk through how we improved them. It is a
recording, made on December 9, 2026. Nothing in it reruns live, and nothing changes your own
package. Running it live takes a long time and costs real money, which is why it is recorded.

The agent loads two packages into your running Publisher, beside yours, with no restart:

- `feederwatch-reference`: the finished model, `examples/feederwatch`, and its own app (the
  command is under "If you're behind").
- `feederwatch-optimization`, in a separate environment named `recordings`: the recorded runs
  and an app that shows them. The agent runs, from the clone's root:

```bash
examples/feederwatch-evals/scripts/fetch-recording.sh   # does nothing if Step 1 already fetched it
curl -s -X POST localhost:4000/api/v0/environments \
  -H 'content-type: application/json' -d '{"name":"recordings"}'
curl -s -X POST localhost:4000/api/v0/environments/recordings/packages \
  -H 'content-type: application/json' \
  -d "{\"name\":\"feederwatch-optimization\",\"location\":\"$PWD/examples/feederwatch-evals/recorded-run/feederwatch-optimization\"}"
```

Then it walks you through three stops, on the board:

1. **Quality.** An agent answered 88 test questions whose right answers were already known, and
   each answer was scored. Then a change to the model was kept only if more answers came out
   right. You see how one question is answered and scored
   (http://localhost:4000/environments/recordings/packages/feederwatch-optimization/index.html?target=feederwatch#/life-of-a-question),
   the score before and after on the Overview page, and the changes that were kept, with their
   code: clearer descriptions on several fields, so the agent picks the right one, and a few new
   measures, such as a count of sites with cats.
2. **Speed.** You see how Publisher saves a query's results as a table and answers later queries
   from it
   (http://localhost:4000/environments/recordings/packages/feederwatch-optimization/index.html?target=feederwatch#/life-of-a-stored-table).
   Then the Latency page: a dashboard of ten charts, over every FeederWatch season since 1988-89,
   went from about half a minute to under two seconds. Every answer stayed the same. The code is
   `examples/feederwatch-evals/latency/slow-to-fast.diff`: a few tags in the model that tell
   Publisher which results to save.
3. **The record.** Each run has its own page in the app, showing what was tried. In real use, a
   person would review each kept change as a pull request.

What was recorded, and how, is in `examples/feederwatch-evals/README.md`.

Skills: eval-report, malloy-materialization. Look at: the optimization app.

## Wrap up

Say "Review it and wrap up." The agent reviews your model and lists what you built, with the
page to open for each. It leaves the server running so the links work, and tells you how to stop
it and how to start it again (`npm start` in `examples/intro-to-publisher/work/`). Your package
stays in `work/` for next time. If you want a copy that can no longer change, ask "Publish
version 1.0" first (malloy-publish).

## Credit

Project FeederWatch is operated by the Cornell Lab of Ornithology and Birds Canada, and its data
belongs to them and to the thousands of participants who collected it. See
`examples/feederwatch/README.md` for the citation.
