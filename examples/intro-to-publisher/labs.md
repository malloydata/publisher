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
heading. The agent ends each step by offering the next one, except at the break between the labs. Pick it, or type the next line in
Claude Code yourself.

The tour has two labs.

- **Lab 1, steps 1 to 6: your own model, built live.** The agent models the data, builds a
  report on it, answers your questions, builds a data app, and sets who sees what. There is no
  single right model to match. The model follows your choices.
- **Lab 2, step 7: a walkthrough.** You look at a recording of how we improved a finished
  model. An app walks you through it: one question the agent got wrong, and the change to the
  model that made it right; then one slow query, and the change that made it fast. Nothing
  reruns live.

Between the labs there is a stop: a good place for a break.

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

Start Claude Code in the clone's folder, as this command does. A session started anywhere else
does not find the tour or the agent's Malloy tools, so the agent checks this before anything
else: if you started somewhere else, it stops and gives you the two commands to start again in
the clone's folder. Then type "Run the intro to Publisher." If
Claude Code does not recognize it, type "Read skills/intro-to-publisher/SKILL.md and follow it."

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
  npm create --yes @malloy-publisher/malloy-package@latest feederwatch -- --data ../../feederwatch/data/observations.parquet
  cp ../../feederwatch/data/sites.parquet ../../feederwatch/data/species.parquet feederwatch/data/
  mkdir -p feederwatch/public && cp ../board/* feederwatch/public/
  ```
  `--yes` is npm's own flag and goes before the package name: it stops npm asking whether to
  install the generator. Everything after the lone `--` goes to the generator, which takes only
  its own flags.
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
3. Choose **Reconnect**. Ignore "Authenticate", which the panel lists first. Then, in Claude
   Code, type *done*.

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
step, its goal and the pages shown in it, so you can click back through them at the end. The
agent also gives every page's address in the chat.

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
   source, and a count of rows. This is where you start. This file is private to the package:
   `index.malloy` says which sources people and agents may query. So this file's **Model** tab
   only points to `index.malloy`, and its **Code** tab shows the model as it is written.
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

   The model publishes only these named, described fields. The raw columns under them stay out
   of sight, so nobody, person or agent, picks `HOW_MANY` in place of birds counted.

   Every field has a description. Publisher shows it on the model page, and it is what an
   agent's search reads to find the right field when you ask a question in plain words (step 4).
4. **Look at it.** On the model page, you run the nested view and see its few lines of Malloy
   beside the much longer SQL Publisher wrote for it: the **<>** (Malloy) and **SQL** buttons on
   the open view. The SQL keeps only the rows FeederWatch marks valid, though the Malloy never
   says so: the rule is written once in the model, and every query, yours or an agent's, gets it.
5. **Your own definition.** Some terms the data does not define. Which states and provinces make
   up the Pacific Northwest? Is British Columbia in it? The agent offers a few such terms, and
   **you decide** one, with one question about its edge case. The agent writes it as a
   dimension whose description records your decision, and a view on it that you run. The model
   is where that definition lives, so every report, app and agent uses the same one.

Skills: malloy-modeling and the skills it routes to, malloy-queries, malloy-charts. Look at: the
package page, http://localhost:4000/default/feederwatch, and the model page, whose address the
agent gives you.

If you're behind: load the reference package and open its model page,
http://localhost:4000/default/feederwatch-reference/index.malloy?source=observations.

## Step 3: "Build a report."

**Goal:** a dashboard that answers one question about your data, which you change yourself.

The agent proposes two subjects drawn from your model, one using the definition you made in step
2, such as how birds per checklist differ across your regions, season by season. **You decide**:
pick one or name your own. The agent writes a report on it: a page of charts on the model's
views, laid out as a grid, with a title that says what it shows. It opens it in Publisher. Then
you:

1. Click **Edit**, top right.
2. Drag a chart's edge to resize it, or click **+ Add** for a new one. The bar says "Draft
   saved" as you go; the file is written only when you click **Done**.
3. Click **Done**, then **View code** to see the file.

The agent shows you the lines of the file that changed, and what each does.

Skills: malloy-reports. Look at: your report in Publisher.

## Step 4: "Ask questions."

**Goal:** a plain-language answer from your model, and how the agent found it.

1. **Ask.** The agent suggests a few questions in the chat, built from your own model, of a
   shape such as "How many Dark-eyed Juncos were counted at urban sites last winter?". Ask one
   or two, or your own. It answers from your model, never from the raw tables under it, and
   states its assumptions. When a question needs a measure or a view your model does not have
   yet, the agent adds it and tells you. When you're ready to move on, type *done* in Claude
   Code.
2. **How it found the answers.** Once, the agent says what its search matched and why: the
   descriptions you saw in step 2, and, for a value such as "urban", the field it indexed. The
   search reads those descriptions, so a clearer one is how a plain-English question finds the
   right field.
3. **The logs.** You open Publisher's logs, where every call the agent just made is listed: each
   search with its targets, each query with its Malloy. That ends the step.

Skills: malloy-analysis, malloy-phrase-detection, and malloy-model when a question needs a new
measure or view. This step needs the Malloy tools: if they are missing, reconnect `/mcp` first.

## Step 5: "Build a data app."

**Goal:** you click through your own web page on the same views: a summary page, then one
state, then one species.

The agent names the app first, then builds it on the model's views and opens it. Building it
takes several minutes. Once built, it opens in a few seconds. The **ⓘ** in a chart's corner shows how that chart is made: click it, then open "Its
query: the Malloy, the SQL and the rows". For ideas, the agent can look at the finished app in
`examples/feederwatch/public/`.

Skills: malloy-html-data-apps. Look at: your app, at
http://localhost:4000/environments/default/packages/feederwatch/.

If you're behind: load the reference package and open its app,
http://localhost:4000/environments/default/packages/feederwatch-reference/.

## Step 6: "Decide who sees what."

**Goal:** each person sees only what they should. Access rules live in the model, beside each
field's meaning and description, so every app, report and agent gets the same rules. FeederWatch
has no real roles, so the tour makes up two for the demo: analysts, who each work on one state,
and coordinators, who run the project.

- The model offers only the sources people should use. It hides the raw tables and the pieces
  it builds from them.
- An analyst sees only rows from their own state.
- Only a coordinator sees details about each counting site.

The steps:

- The agent proposes the usual setup, based on what your app shows, such as where participants
  live. Analysts see only their state, coordinators see everything, and nobody sees a
  participant's exact home location. **You decide** with one question. Choose "Let me choose" to
  set each part yourself.
- The agent writes the rules and says in one sentence what changed.
- The agent asks Publisher for one site's exact location in front of you, and you see it
  refused. The field is not published, so no query, report or agent can reach it.
- You see it in your app: its **Viewing as** menu picks who you are. Pick an analyst role, and
  the rows change to that state's. The app is the same for everyone; the rows differ because the
  rule is in the model.
- Your report from step 3 now reads "Access denied" in Publisher. That is the rule working: the
  values that say who you are must come from a login system, there is none on your laptop, and
  the report page has no menu to stand in for it. The app's **Viewing as** menu does.
- The agent shows the few lines of Malloy that enforce the rule, including the `#(secure)` mark
  on the values that say who you are: the ones a login system must always set. The menu is
  testing them, and every app, report and agent gets the same rule.
- When you type *done*, the agent sums up Lab 1 and stops. The tour bar says "Lab 1 complete".
  It is a good place for a break. When you're ready, type *start lab 2* in Claude Code.

Publisher logs no one in. Instead, each request says who it is for, for example "analyst, New
York". Publisher calls these values givens. On your laptop, the app's "Viewing as" menu fills
them in, so anyone can pick anyone. That shows how the rules behave. It does not lock anything.
In a real deployment, the login system in front of Publisher fills them in from the person's
verified account and replaces anything the app or agent sent, so the person cannot change them.
That holds only while it is the only way to reach Publisher.

Skills: malloy-model, its access-control section; malloy-html-data-apps for the app's "Viewing
as" menu. Look at: your app. Not the model page, for now: it cannot yet run a view on a source
whose rule reads a list of values, such as the states an analyst works on (a fix is in
progress).

## Step 7 (Lab 2): "Start lab 2."

**Goal:** see, on a real run, how an agent working with Publisher made a model's answers more
often right and its queries faster.

In Lab 1 you published a model, and people and agents asked it questions. Over time you want
those answers right, and fast. A loop does that work: an agent answers test questions whose
right answers are known, and a change to the model is kept only if more answers come out right.
It takes a while and costs money to run, so Lab 2 is a recording of one run on a finished
FeederWatch model. Nothing in it reruns live, and nothing changes your own package.

The agent loads two packages into your running Publisher, beside yours, with no restart:

- `feederwatch-reference`: the finished model, `examples/feederwatch`, and its own app (the
  command is under "If you're behind").
- `feederwatch-optimization`, in a separate environment named `recordings`: the recorded run and
  an app that shows it. The agent runs, from the clone's root:

```bash
examples/feederwatch-evals/scripts/fetch-recording.sh   # does nothing if Step 1 already fetched it
curl -s -X POST localhost:4000/api/v0/environments \
  -H 'content-type: application/json' -d '{"name":"recordings"}'
curl -s -X POST localhost:4000/api/v0/environments/recordings/packages \
  -H 'content-type: application/json' \
  -d "{\"name\":\"feederwatch-optimization\",\"location\":\"$PWD/examples/feederwatch-evals/recorded-run/feederwatch-optimization\"}"
```

Then, in Publisher:

1. **How it works.** The app's first page shows the two loops: one makes answers right, one
   makes queries fast.
2. **Quality.** The app walks you through one real question, from wrong to right, in bubbles on
   its own pages: what the agent answered, what its search missed, the change to the model, and
   the same question answered again. Click **Next** in each bubble, and ask the agent anything as
   you go.
3. **Latency.** The same, for one slow query: how slow it was, the change that stored its
   result as a table, and the same query after.
4. **The result.** The Overview page: how many answers were right, and how fast a typical query
   was, at the first measurement and at the latest. In real use, a person reviews each kept
   change as a pull request.

What was recorded, and how, is in `examples/feederwatch-evals/README.md`.

Skills: eval-report, malloy-materialization. Look at: the optimization app.

## Wrap up

Type in Claude Code: "Review it and wrap up." The agent reviews your model, then the tour bar opens its **All
steps** page, where you can click back through every step. The agent and lists what you built, with the page to open for
each. It leaves the server running so the links work, and tells you how to stop
it and how to start it again (`npm start` in `examples/intro-to-publisher/work/`). Your package
stays in `work/` as long as the clone does. If the clone is in a temporary folder, the agent says
so and offers to copy the package somewhere you name. If you want a copy that can no longer change, ask "Publish
version 1.0" first (malloy-publish).

## Credit

Project FeederWatch is operated by the Cornell Lab of Ornithology and Birds Canada, and its data
belongs to them and to the thousands of participants who collected it. See
`examples/feederwatch/README.md` for the citation.
