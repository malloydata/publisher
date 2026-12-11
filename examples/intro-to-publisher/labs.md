<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Intro to Publisher: the FeederWatch tour

A hands-on tour of Publisher on real data: Project FeederWatch's winter bird counts at backyard
feeders across the US and Canada. You work only in Claude Code. You never edit a file or write
code. You make the decisions. The agent does the work, shows you what it wrote, and tells you
where to look.

The tour runs in steps. Each starts with one line you type in Claude Code, shown in the step's
heading. The agent ends each step by offering the next one. Pick it, or type the next line in
Claude Code yourself.

The tour has two labs.

- **Lab 1, steps 1 to 6: your own model, built live.** The agent models the data, builds a
  report on it, answers your questions, builds a data app, and sets who sees what. There is no
  single right model to match. The model follows your choices.
- **Lab 2, step 7: a walkthrough.** You look at a finished app and model, and at a recording of
  how we improved them. An agent answered test questions against the model, and one change made
  more of its answers right. Then Publisher saved the results of slow queries as tables, which
  made the slowest dashboard fast. Nothing reruns live.

If you fall behind in Lab 1, the agent can load a finished copy beside yours so you can look at
it. It never changes your own work.

## Words you will see

- **Publisher:** a server that answers questions about data, for apps and for agents like
  Claude Code. In this tour it runs on your laptop, and its pages open in your browser at
  http://localhost:4000.
- **Malloy:** the language the agent writes to describe the data. You never write it.
- **Model:** the Malloy files that describe the data: what each column means and how to compute
  totals from it.
- **Source:** one table as the model describes it, such as a table with one row per checklist.
- **Field:** a column of a source. A **dimension** is a field you slice by, such as state. A
  **measure** is a field computed over many rows, such as a total or a count. A **join** says
  how two tables connect. A **view** is a saved query on a source.
- **Package:** a folder Publisher serves: the data, a model that describes it, and any apps.
- **Environment:** a named group of packages. Yours is `default`.
- **Report:** a page of charts on the model, which you can rearrange in Publisher.
- **Data app:** a web page in your package that shows charts and tables from the model.
- **Tour bar:** the bar along the top of Publisher in your browser. It says which step you're on
  and what to do next.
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

**Goal:** the data is downloaded, you have your own package, and Publisher is running and open in
your browser. Nothing ready-made is loaded.

A **package** is a folder Publisher serves: the data, a model that describes it, and any apps.
The agent creates a starter package for you, named `feederwatch`, with the bird data in it.

The agent does all of this, and shows each command before it runs it:

- Checks ports 4000 and 4040 are free. The tour needs exactly these: every address here uses
  4000, and the tour bar does not work on another port. If another program holds one, the agent
  names the program and its folder and stops. It never stops another program; you decide what to
  do.
- Downloads FeederWatch's May 2024 files from Cornell with `examples/feederwatch/scripts/fetch.sh`
  (about a minute). It also downloads the recording Lab 2 shows, with
  `examples/feederwatch-evals/scripts/fetch-recording.sh` (1.5 MB, a few seconds).
- Creates your starter package with Publisher's package generator, in
  `examples/intro-to-publisher/work/`, which is never committed. Then it copies in the other two
  data files and the tour bar:
  ```bash
  mkdir -p examples/intro-to-publisher/work && cd examples/intro-to-publisher/work
  npm create @malloy-publisher/malloy-package@latest feederwatch -- --data ../../feederwatch/data/observations.parquet
  cp ../../feederwatch/data/sites.parquet ../../feederwatch/data/species.parquet feederwatch/data/
  mkdir -p feederwatch/public && cp ../board/* feederwatch/public/
  ```
- Changes two settings before the first start. It adds `"modelPage": "viewer"` to
  `work/publisher.config.json`, so Publisher shows each source as a page that lists its fields,
  their descriptions and its access rules. And it turns on Publisher's log of the agent's tool
  calls, which you open in step 4, by adding `--logs-enabled` to the `start` and `reset` scripts
  in `work/package.json`, keeping the server version the generator wrote:
  ```bash
  node -e 'const f="package.json",p=JSON.parse(require("fs").readFileSync(f));for(const k of["start","reset"])if(!p.scripts[k].includes("--logs-enabled"))p.scripts[k]+=" --logs-enabled";require("fs").writeFileSync(f,JSON.stringify(p,null,2)+"\n")'
  ```
  The generator also writes files for an agent into `work/` and prints advice about them. Ignore
  it: Claude Code already has the skills and the Malloy connection from the clone's root.
- Starts Publisher in the background (`npm start` in `work/`, on Node 24). It runs in watch mode:
  each time the agent saves the model, Publisher reads it again, so the change shows within
  seconds. A save with an error is skipped. The agent reads the server's output itself.
- Opens Publisher in your browser, with the tour bar along the top, at
  http://localhost:4000/environments/default/packages/feederwatch/board.html. Keep it beside
  Claude Code.

**You** do one thing:

1. In Claude Code, run `/mcp`.
2. Select `malloy`.
3. Choose **Reconnect**. Ignore "Authenticate", which the panel lists first.

Claude Code tried to connect before Publisher was running, so it has to connect again.

The package page also lists the tour bar under **Apps**, as "Intro to Publisher: FeederWatch".
Ignore it: it is already open.

Skills: malloy-getting-started.

### The tour bar

The bar along the top of Publisher says which step you're on and what to do next. Under the
steps, the agent writes a line or two on what it just told you in the chat, and under **Your
turn**, a numbered list of what to do now: one click, or one thing to type in Claude Code, per line. Below the
bar is the Publisher page the agent is showing you. You can click around in it.

The bar has two tabs. **This step** is the page the agent is showing. **All steps** lists every
step, its goal and the pages shown in it, so you can click back through them at the end. "Open in
new tab" opens what you are looking at in its own tab. The agent also gives every page's address
in the chat.

If a save of the model has an error that is still there a few seconds later, the bar shows a red
banner.

## If you're behind

The agent can load a finished model, `examples/feederwatch`, as a second package named
`feederwatch-reference`, beside yours. It changes nothing of yours. It loads in a second, with
its data, and needs no restart and no reconnect. The agent runs this from the clone's root:

```bash
curl -s -X POST localhost:4000/api/v0/environments/default/packages \
  -H 'content-type: application/json' \
  -d "{\"name\":\"feederwatch-reference\",\"location\":\"$PWD/examples/feederwatch\"}"
```

Open it in Publisher under the `feederwatch-reference` package. It is one finished example,
not the right answer. Your definitions may differ, and that is fine. The agent can also do any
part of a step for you on your own model, and tell you what it did.

## Step 2: "Model the data."

**Goal:** you see the raw data become a model, and you see what a model is made of. The agent
builds it in several minutes, and tells you when it is done.

1. **The raw data.** You look at the data as it arrived: on the package page, under **Data**,
   click `data/observations.parquet` to see its columns. They are codes, such as
   `SUBNATIONAL1_CODE` for the state and `HOW_MANY` for the count.
2. **The starter model.** On the package page, under **Models**, click `feederwatch.malloy`: one
   source, and a count of rows. This is where you start.
3. **The model.** The agent builds the model into that same file, without stopping to ask. The
   page shows the file's code, which fills in as the agent saves, and the tour bar says it is
   working and for how long. The data raises choices, such as whether to keep counts
   FeederWatch's reviewers have not yet checked. For each, the agent takes the default its
   skills recommend, and writes the choice into the description of the field it affects. The
   agent chooses the names from the data. The model has at least one join, a dimension computed
   from other columns, a measure that is a ratio, a few views and one nested view. When it is
   done, the agent says what the model is made of:
   - **Dimensions** are what you slice by, such as state, season or species. Some are computed
     from other columns.
   - **Measures** are totals and counts, such as birds counted, or birds per checklist.
   - **Joins** are how the tables connect, such as each count to its species.
   - **Views** are saved queries. A nested one puts a small table or chart inside each row, such
     as the top species inside each state.

   Every field has a description. Publisher shows it on the model page, and it is what an
   agent's search reads to find the right field when you ask a question in plain words (step 4).
4. **Look at it.** On the model page, you run the nested view and see its few lines of Malloy
   beside the much longer SQL Publisher wrote for it: the **<>** (Malloy) and **SQL** buttons on
   the open view.

Skills: malloy-modeling and the skills it routes to, malloy-queries, malloy-charts. Look at: the
package page, http://localhost:4000/default/feederwatch, and the model page, whose address the
agent gives you.

If you're behind: load the reference package and open its model page,
http://localhost:4000/default/feederwatch-reference/index.malloy?source=observations.

## Step 3: "Build a report."

**Goal:** a dashboard on your model, which you change yourself.

The agent writes a report: a page of charts on the model's views, laid out as a grid. It opens it
in Publisher. Then you:

1. Click **Edit**, top right.
2. Drag a chart's edge to resize it, or click **+ Add** for a new one. The bar says "Draft
   saved" as you go; the file is written only when you click **Done**.
3. Click **Done**, then **View code** to see the file.

The agent shows you the lines of the file that changed, and what each does.

Skills: malloy-reports. Look at: your report in Publisher.

## Step 4: "Ask questions."

**Goal:** a plain-language answer from your model, and how the agent found it.

- The agent suggests a question built from your own model, of a shape such as "How many
  Dark-eyed Juncos were counted at urban sites last winter?", and answers it. For more ideas, see `examples/feederwatch/QUESTIONS.md`, or ask
  your own.
- Then it stops and shows how it searched your model. First the assumptions the answer made.
  Then one line for each thing the question needs: the field it matched, or the value it found
  in your data, with the lines of your model that made it match: the description you saw in
  step 2 (its `#(doc)` line), the field itself, and `#(index)` when a value was found. The
  search reads those descriptions, so a clearer description is how a plain-English question
  finds the right field. If a question finds the wrong one, improve its description.
- It answers from your model, never from the raw tables under it, because the raw tables skip
  the model's rules, such as which counts are kept. It says which source and measures it used.
- Then you open Publisher's logs, where every tool call the agent made is recorded, and find
  both of its calls: the search, with its targets, and the query, with its Malloy.
- When a question needs a measure or a view your model does not have yet, the agent adds it to
  the model and tells you.

Skills: malloy-analysis, malloy-phrase-detection, and malloy-model when a question needs a new
measure or view. This step needs the Malloy tools: if they are missing, reconnect `/mcp` first.

## Step 5: "Build a data app."

**Goal:** you click through your own web page on the same views: a summary page, then one
state, then one species.

The agent names the app first, then builds it on the model's views and opens it. Building it
takes several minutes. Its first load reads 11 million rows and can take a minute; later loads
are faster. The **ⓘ** in a chart's corner shows how that chart is made: click it, then open "Its
query: the Malloy, the SQL and the rows". For ideas, the agent can look at the finished app in
`examples/feederwatch/public/`.

Skills: malloy-html-data-apps. Look at: your app, at
http://localhost:4000/environments/default/packages/feederwatch/.

If you're behind: load the reference package and open its app,
http://localhost:4000/environments/default/packages/feederwatch-reference/.

## Step 6: "Decide who sees what."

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
  package page lists only what the model offers.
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
as" menu. Look at: the package page, your app.

## Step 7 (Lab 2): "Walk through a real optimization."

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

Then it walks you through three stops, in Publisher:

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

Type in Claude Code: "Review it and wrap up." The agent reviews your model, then the tour bar opens its **All
steps** page, where you can click back through every step. The agent and lists what you built, with the page to open for
each. It leaves the server running so the links work, and tells you how to stop
it and how to start it again (`npm start` in `examples/intro-to-publisher/work/`). Your package
stays in `work/` for next time. If you want a copy that can no longer change, ask "Publish
version 1.0" first (malloy-publish).

## Credit

Project FeederWatch is operated by the Cornell Lab of Ornithology and Birds Canada, and its data
belongs to them and to the thousands of participants who collected it. See
`examples/feederwatch/README.md` for the citation.
