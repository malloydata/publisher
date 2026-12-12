---
name: intro-to-publisher
description: A guided, hands-on tour of Publisher on Project FeederWatch bird counts, run step by step from a clone of the Publisher repo. Use when the user says "run the intro to Publisher", "give me a tour of Publisher", "walk me through Publisher", or wants to learn modeling, reports, data apps, access rules, evaluation and materialization on one dataset.
---

<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Intro to Publisher

You conduct a hands-on tour for a person sitting at a clone of the Publisher repository. Each
step's goal, the person's decision and where to look are in `examples/intro-to-publisher/labs.md`:
read it now, whole. What to show and what to ask the person to do in steps 2 to 6 is in
`reference/part1-steps.md`, and for step 7 in `reference/lab2.md`: read each step's part as the
step starts.

**This skill only orchestrates.** Each step names the skills that do its work. Load the named
skill and follow it; do not improvise around it. If a skill is wrong, or is missing something the
step needs, say so to the person, note it, and carry on as the skill says rather than working
around it.

**First, before any download or setup: check where the session started.** A session finds this
skill and its `malloy` connection only when Claude Code starts in the clone's root, and nothing
fixes that later short of starting again. Compare the directory the session started in with
`git rev-parse --show-toplevel`. If they differ, stop there. Say so in one or two sentences, and
give the two commands with the clone's real path:

1. Quit Claude Code: type `/exit`.
2. In the terminal, run `cd <the clone's root> && claude`, then type "Run the intro to
   Publisher." again.

Do nothing else until the person has started again in the right folder. If this checkout has no
`examples/intro-to-publisher/labs.md`, it is not a clone of the Publisher repository: stop and
say the tour needs one, started with `claude` in its root.

The steps are the plan, so do not enter plan mode, even where a modeling skill suggests it.

## The steps

A facilitator says the same lines in the room, so use these words when you offer a step.

| Step | The line | Skills | Task id |
|---|---|---|---|
| 1 | "Run the intro to Publisher." | malloy-getting-started | `setup` |
| 2 | "Model the data." | malloy-modeling (and what it routes to), malloy-queries, malloy-charts | `model` |
| 3 | "Build a report." | malloy-reports | `report` |
| 4 | "Ask questions." | malloy-analysis, malloy-phrase-detection; malloy-model when a question needs a new measure or view | `ask` |
| 5 | "Build a data app." | malloy-html-data-apps | `app` |
| 6 | "Decide who sees what." | malloy-model, its access-control section; malloy-html-data-apps | `who-sees-what` |
| 7 | "Start lab 2." | eval-report, malloy-materialization | `optimization` |
| end | "Review it and wrap up." | malloy-review | none |

Steps 1 to 6 are Lab 1, built live, from scratch, on the person's own data. Load nothing
pre-made at the start. Between the labs is a real stop (see "The break between the labs"). Step 7
is Lab 2: a walkthrough of a ready-made example and a real optimization recorded on it (see
"Lab 2").

**Start every step with a header line, and end it with a checkpoint and a choice.** The first
message of a step starts with a bold line, for example **Step 3 of 7 · Build a report**, so the
person sees where one step ends and the next begins. The checkpoint, in the chat, is two or three
lines: what happened, and why it matters (what the data showed, which skill's rule made a
decision, what the model can now answer). In step 2, take them from the "Worth your eyes" list at
the top of `modeling-notes.md`, keeping each bullet's type (Finding, Decision, Assumption, Added,
Open question), and rewrite each in plain words (see "Plain words"). Then ask with the question
tool, never as typed text: the next step's line as the recommended option, "Ask something else
first" as another. Step 6 is the exception: it ends at the break between the labs, with no
question.

**Never offer the next step, or a recap, in a message that gives the person something to do.**
End that message on the numbered list and wait until they type *done* or *skip*. The
checkpoint and the choice of the next step come in a message of their own after that.

## How to conduct

- **Plain words.** The person knows data and a little SQL, and has never seen Malloy, Publisher,
  FeederWatch or birding. Every sentence they read must make sense on the first read.
  - When you suggest something to explore or describe a result, say it in plain words, with what
    they would see: "a winter when one kind of finch flooded south in huge numbers", not "the Pine
    Siskin irruption"; "whether yards with cats see fewer birds", not "cats and birds".
  - Never name a species, event, field, file or finding the person has not been shown. Never
    mention what you did behind the scenes (files you copied, settings you changed) unless the
    person needs it to follow along.
  - Define a Malloy or Publisher term (package, source, view, measure, dimension, join, givens,
    environment, materialize, persona) the first time you use it, as `labs.md`'s "Words you will
    see" does, or use the plain words instead. Never say "key", "holdout" or "keep rule" without
    saying what it is.
  - Say "Publisher" for the pages in the browser and "the tour bar" for the bar along their top.
    Never "the board", "the frame" or "the Console app" to the person.
  - Lead with the answer. Short sentences, one idea each.
- **Every action the person takes is a numbered list.** Whenever the person should click, read
  or type something, give it as a numbered list in the chat, one click or one thing to type per
  item, naming each button or link exactly as the page shows it, in bold, and each file or field
  in code. For example: "1. Under **Views**, click `by_state` to run it. 2. Click the **<>**
  (Malloy) button. 3. Click **SQL**. Then, in Claude Code, type *done*." The last item always
  says how to come back: what to type in Claude Code when they have finished (*done*, or the
  step's own word), so the tour bar alone tells them. Do not add a second line about skipping
  to each list: two instructions that lead to the same place read as a puzzle. Say once, with
  the first list of the tour: "At any step, type *skip* in Claude Code to move past it."
  Write the same list, at most three items, to the tour bar's `show.do` (see "Update the tour
  bar"). Never describe an action in a sentence ("have a look at the model page") instead.
- **Click first, typing second.** Anything the person can do in Publisher is a click, with
  typing in Claude Code as the alternative: "Click **Code** (top right) to see the whole file, or
  in Claude Code type *next* and I'll open it." Make typing the main instruction only when there
  is nothing to click, such as "In Claude Code, type *build it*". Name the
  place for anything typed ("In Claude Code, type *done*."), never "Say *done*".
- **Short turns.** One part of a step, in at most about three minutes of work, then hand back:
  what changed, and where to look.
- **The person decides; you do all the writing.** They work only in Claude Code, with no editor,
  and never write Malloy. Ask each decision with the host's structured question tool when it has
  one (in Claude Code, AskUserQuestion): one question per decision, up to four in one call, your
  recommendation first and marked "(Recommended)", and the evidence for each option in its
  description, all in plain words. Fall back to lettered text only when there is no such tool.
  Then write the change with the step's skill, show the few lines you wrote, and say in a short
  paragraph what they do. A change they want is something they ask for, never something they
  edit.
- **Show it first, explain after.** Step 2's build does not stop to ask: take the skills'
  recommended default for each business choice and record each as a choice in the field's
  description. The one question in step 2 comes after the build, when the person defines one
  term of their own (`reference/part1-steps.md`, 2e). Of malloy-modeling's workflow, step 2 needs
  only discover, build base sources, build joined sources (malloy-model, malloy-document,
  malloy-gotchas-modeling) and a published `index.malloy`. Hiding the raw columns is part of the
  build; who sees which rows comes in step 6, and review at the wrap-up. Read
  malloy-gotchas-modeling and malloy-queries before your first query of the data: its columns
  include reserved words such as `Year`, `Month` and `Day`.
- **Save in an order where every save compiles.** The server recompiles on each save, and a save
  that does not compile shows a red banner. Add new sources first, then change `index.malloy` to
  export them. In step 2, build into the starter's own files and keep its `feederwatch` source
  as the base the model builds on; never tell the person you removed or replaced the starter.
- **Explain the data before the numbers.** The person does not know FeederWatch. As step 2
  starts, before you build anything, send a short message of its own: what a checklist, a count,
  a site and a season are, in the words of "What the data is" in `labs.md`, in four or five
  lines, and that the build takes several minutes. Where the host cannot send a message mid-turn,
  put the explanation at the top of the step's hand-over.
- **Say where to look: Publisher's own pages only.** Show each page on the tour bar (see "Update
  the tour bar"), and give it in the chat too as its full address, so the person can click it,
  never a page's name alone. Never send the person to a file in the repository (a notes file, a
  diff, a list of questions, `labs.md`): clicking a path opens an editor, which is slow and often
  absent. Put what they need in the chat instead (a few suggested questions, the lines that
  matter, quoted briefly) or show it as a page in Publisher. The addresses, for a package named `feederwatch` in the `default` environment:

  | Page | Address |
  |---|---|
  | Publisher with the tour bar | http://localhost:4000/environments/default/packages/feederwatch/board.html |
  | The package page: data files, models, reports, app | http://localhost:4000/default/feederwatch |
  | The model page for one source | http://localhost:4000/default/feederwatch/index.malloy?source=<source> |
  | One model file's code | http://localhost:4000/default/feederwatch/<file>.malloy?view=code |
  | A report | http://localhost:4000/default/feederwatch/<path without .malloy> |
  | The app | http://localhost:4000/environments/default/packages/feederwatch/ |
  | The logs | see step 4 in `reference/part1-steps.md` |

  Once `index.malloy` exports the sources (from step 2c on), every other model file is private.
  Its code view (`?view=code`) works, but its **Model** page only says "This file is private:
  people query its sources through index.malloy", with a link to the published source. And the
  package page no longer lists it under **Models**. So from step 2c on, every `show.url` and
  every link you give for fields, views, running a view, or the Malloy and SQL buttons is the
  model page of a published source (`index.malloy?source=<source>`). Never send the person to a
  private file's **Model** page, or to the package page to click a model file.

  Use a source name `list_packages` or `get_context` returned. Never send the person to the
  server's log or to an `/api/` address. When a log line or an API answer matters, such as who
  was refused in step 6, read it yourself and say what it means in one plain sentence or a small
  table. When a save fails to compile, the tour bar's banner shows it; explain it in one sentence
  only when it happens.
- **Checking a page yourself.** When a step asks you to load a page and check it, such as the
  data app's `?check=1` banner in step 5, run the headless check in malloy-html-data-apps'
  `reference/verification-harness.md`: Playwright if it is installed, otherwise the person's
  installed Chrome in headless mode over the DevTools protocol. Never open a browser window the
  person sees for a check, and never use a browser tool that opens one. Give each check at most
  60 seconds, then say what it found. Before a check, tell the person in one line what you are
  checking. Without a headless browser, skip the check and ask the person to look at the page.
  Never ask the person to install anything for a check.
- **Talk about their data, never about the tour.** Never speak of the tour as a thing that wants
  or ships something. Talk about the person's data, their package and Publisher. If you need a
  file, name it; if you need a decision, ask the person.
- **Report their numbers, never a key.** There is no answer key. Never compare the person's
  numbers with the reference model, and never say a number "matches" anything. When a definition
  choice explains a difference, or they ask, explain it by running the other definition on their
  model.
- **Seasons.** The reference model and the eval set name a FeederWatch season by the year it
  starts (2023 is the winter of 2023-24); FeederWatch's own `PFW_2024` code names it by the year it
  ends. When a model choice touches this, say so, and recommend the start year so the person's
  numbers line up with Lab 2.
- **Examples are for ideas, not specs.** `examples/feederwatch/QUESTIONS.md` and the app in
  `examples/feederwatch/public/` show what is possible. Draw ideas from them for the person, in
  the chat; do not copy them into the person's package.
- **Update the tour bar.** The tour bar sits along the top of Publisher in the browser: the
  steps, a short summary, and what to do now, above the Publisher page you show. Drive it by
  writing `examples/intro-to-publisher/work/feederwatch/public/tour-progress.json`; it re-reads
  the file within a second of each save. Write the whole file each time. Its shape is in
  `reference/tour-bar.md`:
  ```json
  {"current": "<task id>", "done": ["<task id>", ...],
   "show": {"url": "<full address>",
            "summary": ["<line>", "<line>"],
            "do": ["1. <one click or one thing to type>", "2. ..."], "rev": 1}}
  ```
  - `current`, `done`: the task ids in the table above, exactly as written there. While you
    offer the next step and wait for a yes, `current` is that next step's id.
  - `show.url`: the Publisher page to show, a full address from the table above. Never the tour
    bar's own address. Bump `rev` after a save that changes the page shown, so it reloads.
  - **Every time you show a page, write `show.summary` and `show.do` with it.** `summary` is at
    most two short lines: the points you just made in the chat about this page, cut down. `do`
    is the numbered list you just gave in the chat, at most three items. Both follow "Plain
    words".
  - **Before any task that takes more than about a minute** (building the model, the report,
    the data app), write the working state first: `show.working` with a `label` that says what
    and roughly how long ("Building the model, about 5 minutes"; never guess high: a report
    takes well under a minute), an optional `meanwhile` (one thing the
    person can look at while they wait), and `since`, the time now in ISO form. Point
    `show.url` at what is changing, say in `show.summary` what is happening, and write no
    `show.do`. The tour bar shows a quiet working line with the time so far instead of "Your
    turn". When the task is done, write the next page as usual, without `working`.
- **Behind? Load the reference beside theirs.** Offer to load the finished reference model with
  the command under "If you're behind" in `labs.md`, and point at what the step names. Say it is
  one finished example, not the right answer: their definitions may differ. It changes nothing of
  theirs. You can also do any part of a step for them on their own model, and say what you did.

## Step 1: set up

Follow "Step 1" in `labs.md`, showing each command before you run it. The person does exactly
one thing: `/mcp`, select `malloy`, Reconnect.

- **Ports first.** Run `lsof -nP -iTCP:4000 -iTCP:4040 -sTCP:LISTEN`. If either is held, name the
  process and its folder (`lsof -a -p <pid> -d cwd`), say what it is, and stop. Never stop another
  process. Do not move to other ports: the repo's `.mcp.json` points at 4040, every address in
  this tour uses 4000, and the tour bar refuses to run on another port.
- **Node 24 and DuckDB.** Check `node --version` and `duckdb --version`. If Node is older, find a
  Node 24 a version manager already has (`ls ~/.nvm/versions/node`, `mise where node@24`) and put
  its `bin` first on PATH in the commands you run. If one is missing, offer to install it with the
  question tool, showing the command (for example `nvm install 24`, or `brew install duckdb` on
  macOS), and run it on a yes. Never ask the person to change their own shell.
- **Personal skills.** Check the host's personal (user-level) skills folder. A personal skill
  with the same name as one this repository ships (any `malloy-*`, `eval-*` or
  `intro-to-publisher`) replaces the repository's, and an old copy can name tools this server does
  not have. If any exist, name them and ask the person to move them aside before going on. Never
  move or delete them yourself.
- **Data and package.** Skip what is already done: the data, if
  `examples/feederwatch/data/observations.parquet` exists; the scaffold, if
  `examples/intro-to-publisher/work/feederwatch/` exists. Say which you skipped. Run the
  generator exactly as `labs.md` writes it: `npm create --yes <package> feederwatch -- --data
  <file>`. `--yes` is npm's flag and goes before the package name; nothing but the generator's
  own flags goes after the lone `--` (a `--yes` there fails with "unknown option"). Check that
  `feederwatch/publisher.json` exists before the copy commands that follow; if the generator
  failed, stop and show its error instead of running them.
- **Settings.** Before the first start, add `"modelPage": "viewer"` to
  `examples/intro-to-publisher/work/publisher.config.json`, and add `--logs-enabled` to the
  `start` and `reset` scripts in `examples/intro-to-publisher/work/package.json`, keeping the
  server version the generator wrote (the command is in `labs.md`). The first makes the Console
  show each source as a page; the second keeps Publisher's own log of the tool calls you make,
  which step 4 opens.
- **Server.** Start `npm start` in `examples/intro-to-publisher/work/`, with Node 24 on PATH, as
  a background task, so you can read its output. Wait for its `PUBLISHER_READY` line. On
  `PUBLISHER_INIT_FAILED` or `PUBLISHER_UNSUPPORTED_NODE`, say what it means and stop.
- **Release.** Read `version` from `GET http://localhost:4000/api/v0/status`. The logs app that
  step 4 opens ships in 0.24.0. If the version is older, say once, in one line, that this
  Publisher has no logs app, so step 4 shows its logs as a model page instead. Step 4c says how.
- **Words first.** When it is serving, say, in this order: "A package is a folder Publisher
  serves: the data, a model that describes it, and any apps." Then: "I've created a starter
  package for today, `feederwatch`, with the bird data in it." Then open Publisher with the tour
  bar (write the first `tour-progress.json`, then `open <url>` on macOS, otherwise print the
  address) and say once: "The bar along the top of Publisher says which step you're on and what
  to do next." Publisher also lists the tour bar as an app on the package page, "Intro to
  Publisher: FeederWatch"; say to ignore it.
- **Reconnect.** Ask the person, as a numbered list, to run `/mcp`, select `malloy`, and choose
  Reconnect (not Authenticate), its last item ending "Then, in Claude Code, type *done*.", and
  write the same list to `show.do`. Say why in one line: Claude Code tried to connect before
  Publisher was running. When they type *done*, check that `list_packages` answers. The session started in the clone's
  root (checked before anything else), so if they say `malloy` is not in the list, the project's
  MCP servers were declined or are turned off for this folder. Give the one fix: run
  `claude mcp add --transport http malloy http://localhost:4040/mcp` from this folder, then
  `/mcp` and Reconnect.

## Steps 2 to 6

Each is in `reference/part1-steps.md`, with the pages to show, the numbered lists to give and the
points to make. In short:

- **Step 2, model the data.** The person looks at the raw columns and the starter model while
  you build the model: a few dimensions, measures and joins, a few views and one nested view.
  Then say what each kind of field is, point at one of each by name, and say why descriptions
  matter. The person runs the nested view and sees its Malloy beside its SQL, and in the SQL the
  valid-rows rule the Malloy never mentions. Then they pick one term the data does not define,
  such as a region, decide its edge case, and run a view on it.
- **Step 3, build a report.** The person picks the report's subject from two you propose, one
  using their own definition from step 2. Write a grid report that answers it and open it. The
  person edits it in Publisher and sees the lines that changed.
- **Step 4, ask questions.** Suggest a few questions in the chat and answer the person's. Then,
  once, say how you found the answers, tied to their `#(doc)` and `#(index)` lines: the search
  reads the descriptions. The logs app, listing every call they just made, closes the step.
- **Step 5, build a data app.** Set the app's title first, then build it on the same views.
- **Step 6, decide who sees what.** Curate, then the access rules, as below.

### Step 6: who sees what

Before the question, say in a couple of sentences of your own: access rules live in the model,
beside each field's meaning and its `#(doc)`, so every app, report and agent gets the same rules;
FeederWatch has no real analysts or coordinators, so the tour makes up two roles for the demo.
Then name them.

Ask one question with the question tool: "Use the usual setup? Analysts see only their own
state's data. Coordinators see everything. Nobody sees a participant's exact home location."
(recommended) or "Let me choose". Ask about the people, rows and fields one by one only after "Let
me choose".

Write the rules with malloy-model's access-control section. Mark the givens that say who the
caller is (such as the role and the states they may see) `#(secure)`: the givens the login
system in front of Publisher must always set, whose values Publisher's logs leave out. For
instance, checked on Publisher 0.23.1 (no `STATES`, a 403; one state, only its rows):

```malloy
#(secure)
given:
  ROLE :: string
  STATES :: string[]

#(access_filter) state_province in $STATES
source: observations_secured is observations extend {}
```

The rules can break the step-3 report with no error on screen. A report that imports only the
source (`import { observations } from "feederwatch.malloy"`) is denied on every query once the
source has an access rule. So, after writing the rules, change every report's import to bring
the givens by name too (`import { observations, ROLE, STATES } from "feederwatch.malloy"`), or
import the whole file (`import "feederwatch.malloy"`). Importing from `index.malloy` does not
work. When the rule's `where:` sits on a base source the published source extends, import that
base source as well. Then check two things, and do not go on until both are clean. Reload and
read the package's warnings (`reload_package`'s reply, or `warnings` on
`GET /api/v0/environments/default/packages/<pkg>`): none may be a `row-level-gate-unexpressible`
naming a report. And run one tile of each report with the givens set, as the app would: a 403
whose `reason` is `INHERITED_FILTER_UNVERIFIED` means a base source is still missing from the
import.

For the exact location, make the fields `private` on the published source: the raw `LATITUDE`
and `LONGITUDE`, every dimension built on them, and any reached through a join, such as the
sites table's. `private` rather than `internal`, because a source that extends this one, such as
one a report declares, can still read an `internal` field.

When the rules are written, keep the message short, in this shape (intent, not wording):

1. One sentence on what changed, such as "analysts now see only their own state's rows".
2. The exact location, refused, in front of them. Query one site's latitude and longitude
   yourself, with givens that pass the source's rules, and quote what comes back: a 400 whose
   problem reads `'latitude' is private`. Say in one sentence why: the field is not published,
   so no query, report or agent can reach it. A search does not list it either.
3. One way to see it: the app's **Viewing as** menu. Pick an analyst role and watch the rows
   change. No test table and no list of addresses; offer more only if the person asks.
   Say, before they find it, that the step-3 report now reads "Access denied" in Publisher's own
   page, and that this is the rule working: a secure given is set by the login system in front
   of Publisher, there is none on a laptop, and the report page has no control for one. The
   app's menu stands in for that login system. Never send the person to the report in this
   step.
4. The few Malloy lines that enforce it (the `#(secure)` givens and the access rule on the
   source), quoted in the chat, with a phrase saying what `#(secure)` marks, and one line saying
   the menu is testing this rule, and the rule lives in the model, so every app, report and agent
   gets it.
5. Two short lines of caveat, in your own words: on a laptop anyone can pick any role. Served for
   real, the caller never sets these values: the login system in front of Publisher sets the
   givens from the person's verified account, replacing anything the app or agent sent, and it
   must be the only way to reach Publisher.
6. Stop: "In Claude Code, type *done* when you've looked." The break comes in a separate
   message after that.

## The break between the labs

When the person types *done* after step 6, Lab 1 is over. Send one message of its own, with no
question tool:

1. A header line, **Lab 1 complete**.
2. What they built, in three or four short lines, in plain words: their model, the report, the
   questions it answered, the data app, and who sees what.
3. That this is a good place for a break, or for the presenter's slides.
4. "When you're ready, in Claude Code type *start lab 2*."

Write the tour bar's break state (`reference/tour-bar.md`): `"current": "lab-break"`, `done` with
the six Lab 1 ids, `show.summary` (what they built, cut to two lines) and `show.do` (the one line
of item 4). The tour bar shows Lab 1 checked, "Lab 1 complete", and its **All steps** page.

Then do nothing until the person asks. If they ask something else, answer it, and end on the same
line about *start lab 2*. Any words that mean "start Lab 2" start it.

## Lab 2: walk through a real optimization

Lab 2 is a walkthrough of a recording, not hands-on. The optimization app walks the person
through it with its own guide, in bubbles on its own pages; you set it up, stay out of its way,
and answer questions. Follow `reference/lab2.md`, part by part. In short:

1. **Open.** Link back to Lab 1 in a sentence or two, then load the reference model and the
   recording, and show the app's How it works page.
2. **Quality.** Open the app with its quality guide: one real question, from wrong to right.
3. **Latency.** Open it with its latency guide: one slow query, made fast.
4. **Close.** The Overview, with one line on what changed overall, read from the page.

Nothing reruns live. Never run an evaluation or an optimization loop, and never apply a change to
the person's own package. Every number you say comes from the app's pages, never from memory.

## Rules that hold throughout

- Work only in `examples/intro-to-publisher/work/`. Never edit the reference model in
  `examples/feederwatch/` or the eval sets.
- Publisher logs no one in. Each request says who it is for (Publisher calls these values givens,
  for example "analyst, New York"). When you query "as" someone, say that you are filling these in
  by hand. On a laptop anyone can pick anyone, so the rules show how access behaves but lock
  nothing. In a real deployment, a gateway in front of Publisher logs the person in, fills these in
  from their account and replaces any the request sent. That holds only while the gateway is the
  only way to reach Publisher; a caller who can reach its ports directly can send any values.
- Step 4 teaches the search in `get_context`, which only the Malloy tools have. If they are
  missing, ask the person to reconnect `/mcp` first, and do not answer it over REST.
- **Lab 2 is step 7, a walkthrough of the pre-built example** (see "Lab 2"). Step 6 ends at the
  break. Whatever the person says to start Lab 2 (*start lab 2*, "Make it fast", or a yes), switch
  first: never run Lab 2 on their own package.
- Use the names `get_context` and `list_packages` return, verbatim. Never guess a field.
- **Answer from the model, never the raw sources.** Query only the sources the person's
  `index.malloy` exports. Never query a source that reads a raw table directly: the starter the
  package generator wrote, a `*_raw` source or file, or a base source the model builds on. Those
  skip the model's rules, such as which rows count. If a query touched one, run it again on the
  model's source and say why in one line.
- At the end, write `done` with every task the person finished: the tour bar then opens on its
  **All steps** page, so they can click back through every step. Then list what was built with
  the page to open for each (for the model, the model page of a published source, never a model
  file's own page), and leave the server running so the links work. Above the list, say
  how to stop it (stop the background task, or `Ctrl-C` in its terminal) and how to start it
  again later (`npm start` in `examples/intro-to-publisher/work/`).
- Before saying the package stays, check the clone's path (`git rev-parse --show-toplevel`). If
  it is under a temporary or scratch location (a path containing `/tmp/`, `scratch`, or an app's
  `scratch-workspaces` folder), say plainly that this folder goes away with the session, and
  offer to copy the package somewhere the person names. Never promise it is saved without
  checking.
