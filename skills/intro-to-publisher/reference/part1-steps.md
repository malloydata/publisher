<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Steps 2 to 6, page by page

Each part below is one page shown on the tour bar and one message in the chat. Each message
gives the person a numbered list, one click or one thing to type per item, its last item saying
what to type in Claude Code when they have finished. Anything the person can do in Publisher is a click,
with typing in Claude Code as the alternative; typing is the main instruction only when there is
nothing to click (SKILL.md, "Click first, typing second"). Write the same list to `show.do` and up to two lines to
`show.summary` (see `tour-bar.md`). The addresses are for a package named `feederwatch` in the
`default` environment, on port 4000. Use the names your model and `get_context` return in place
of the ones below; they are examples, and step 2 says which to build.

## Step 2: model the data

### 2a. The raw data

Send the "What the data is" message first (SKILL.md, "Explain the data before the numbers").
Build nothing yet: the person sees the data, then the starter, before anything changes.

- `show.url`: the package page, http://localhost:4000/default/feederwatch
- Say: this is the data as it arrived. Three files, one table each. `observations.parquet` has
  one row per species on one checklist, with codes rather than names.
- The list:
  1. Under **Data**, click `data/observations.parquet`.
  2. Read down the **Columns** list: codes such as `SUBNATIONAL1_CODE` and `HOW_MANY`.
  3. Close it with the **×**, top right. Then, in Claude Code, type *done*.

### 2b. The starter model

- `show.url`: the package page, http://localhost:4000/default/feederwatch
- Say: this is where we start. One source over the file, and one count of rows. A source is
  one table as the model describes it. Next, I build the model into this same file.
- Say also, in one or two plain sentences, what the two model files are: `feederwatch.malloy`
  holds the model and is private to the package; `index.malloy` is the package's front door,
  which says which sources people and agents may query. The file's **Code** tab is where to
  watch the model being written.
- `show.summary`: "This is where we start: one source over the file, and a count of rows." and
  "`feederwatch.malloy` is private to the package: `index.malloy` says which sources people
  and agents may query."
- The list:
  1. Under **Models**, click `feederwatch.malloy`. It opens on its **Code** tab.
  2. Read the code: one `source:` and a count of rows.
  3. In Claude Code, type *build it* when you have read it.
- If the package page lists only `index.malloy`, show
  http://localhost:4000/default/feederwatch/feederwatch.malloy?view=code instead, and drop item 1.

### 2c. Build the model, while the person watches

Before you start, write the working state (SKILL.md, "Update the tour bar"):

- `show.url`: http://localhost:4000/default/feederwatch/feederwatch.malloy?view=code . In watch
  mode the code view reloads on each save, so the person watches the file fill in. This file is
  private, so its page is for code only: never point the person at its **Model** button.
- `show.summary`: "I'm building the model into `feederwatch.malloy`. Watch the code fill in as
  I save." and "This file is private to the package: `index.malloy` says which sources people
  and agents may query."
- `show.working`: `label` "Building the model, about 5 minutes", `meanwhile` "Open
  data/species.parquet and data/sites.parquet to see the other two tables.", `since` now.

Build with malloy-modeling and the skills it routes to (SKILL.md, "Show it first, explain
after"). You choose the names and the code from the data. Tell the person in one line when the
model is done.

**What the model needs,** whatever else the data suggests, because 2d and step 4 point at
these kinds of things:

- At least one **join**, for instance each count to its species, or to its site.
- A **dimension computed from columns** rather than read from one, for instance the season from
  the project period, or a site's housing density in words.
- A **ratio measure** beside the plain totals, for instance birds per checklist beside birds
  counted and checklists.
- A **`#(doc)` on every field**, in plain words, with an example value.
- **Valid rows only, written once.** Rows FeederWatch has not validated (`VALID` is 0) hold
  impossible counts, such as 266,666,666 House Finches. Put `where: VALID = 1` on the base
  source, as `examples/feederwatch/observations_base.malloy` does, never in each measure or view,
  and say it in the source's `#(doc)`. 2d shows it in the SQL.
- **Only the named fields are published.** Each modeled field sits beside the raw column it
  reads, and a person or an agent could pick the raw one by mistake: `HOW_MANY` beside
  `birds_counted`, `PROJ_PERIOD_ID` (which names a season by the year it ends) beside `season`,
  `SUBNATIONAL1_CODE` beside `state_province`. Hide every raw column and publish the named,
  described fields, as `examples/feederwatch/` does: `##! experimental.access_modifiers`, then
  `include { internal: * }` before the `extend` (`observations_base.malloy`), with a `public:`
  list for a raw column worth publishing as it is (`sites.malloy`). An internal column still
  works inside the model, so the fields built on it keep working. 2d shows the result.
- **A count of species counts full species only.** The species table holds more than species:
  "this or that" pairs (a slash in the name), "sp." entries, hybrids, and subspecies groups
  that belong to a parent species. Counting every code gives 472 where 394 are full species.
  The finished example shows one way: `species_level_code` in
  `examples/feederwatch/species.malloy` maps each code to the full species it counts as, and
  leaves out the ones that are not one. Say the choice in the field's `#(doc)`.
- A few **views**, and one **nested view** as the showpiece, with a chart tag, for instance the
  top states, each with its top species.

**Facts about Publisher to build around:**

- **Value search.** `get_context` finds a value the person names (a species, a place type) only
  for a dimension tagged `#(index)` and declared on the source itself, not one reached through a
  join (checked on Publisher 0.23.1). So pick the few dimensions a person would ask about by
  value, declare each on the published source (for instance `species_name is
  species.common_name`), and tag it `#(index)`. A place named in words does not match a code:
  "Ohio" finds nothing in a column of codes such as `US-OH`.
- **Build into the starter.** Grow `feederwatch.malloy`, keep its `feederwatch` source as the
  base (for instance `source: observations is feederwatch extend { ... }`), and add files it
  imports if it grows long. Change `index.malloy` to export the sources people should use.
  Never say you removed or replaced the starter.
- **Every save compiles** (SKILL.md, "Save in an order where every save compiles").
- **The Model view goes through `index.malloy`.** A file other than `index.malloy` is private:
  show it only as code (SKILL.md, under "Say where to look").

For instance, one nested view that compiles and runs on this data, as a table of states with a
small bar chart in each row (about 7 lines of Malloy and about 50 of SQL):

```malloy
#(doc) The ten states and provinces with the most birds counted, each with its three most-counted species.
view: top_species_by_state is {
  group_by: state_province
  aggregate: birds_counted
  limit: 10
  # bar_chart
  nest: top_species is { group_by: species.common_name; aggregate: birds_counted; limit: 3 }
}
```

Compile yours once (`compile_model`, or the compile route with `"includeSql": true`) and say its
real line counts.

**Write down what you chose.** At the top of `modeling-notes.md`, under "Names the tour uses",
one line each: the join, the computed dimension, the ratio measure, the indexed dimensions, and
the nested view. Use these names in 2d and step 4.

When the model is done, say in plain words, one line each:

- **Dimensions** are what you slice by, such as state, season or species.
- **Measures** are totals and counts, such as birds counted.
- **Joins** are how the tables connect, such as each count to its species.
- **Views** are saved queries.

Then point at one of each by its name, with its one line of Malloy: "a dimension computed from
columns, here `<the one you built>`", the ratio measure, the join, the nested view.

Then say why the descriptions matter, in two lines: the `#(doc)` above each field is the
description Publisher shows on the model page, and it is what an agent's search reads to find
the right field. A good description is how a question in plain words finds the right measure;
step 4 shows that search.

### 2d. A tour of the finished model

Write the next page without `working`, on the model page of the published source, not on
`feederwatch.malloy` (a private file: show it only as code).
Give the plain words, the four fields by name and the `#(doc)` lines above in the chat as you
show this page. The names below are the ones you wrote in `modeling-notes.md`.

- `show.url`: the model page, http://localhost:4000/default/feederwatch/index.malloy?source=<source>
- `show.summary`, for example: "Dimensions slice, measures total, joins connect tables, views
  are saved queries." and "Each field's description is what a search reads to find it."
- The list:
  1. Read down **Dimensions**: only the named fields, none of the raw codes from the file.
  2. Under **Views**, click `<the nested view>`, then on the open view **<>** (Malloy) and **SQL**.
  3. In the SQL, find the `WHERE` line on `VALID`. Then, in Claude Code, type *done*.
- If the open view has no **SQL** button, paste the view's Malloy and the SQL's real line count
  in the chat instead, with the SQL's line that keeps valid rows.
- **What the model leaves out.** Say in a sentence which raw columns are hidden, such as
  `HOW_MANY` and `PROJ_PERIOD_ID`, and why: nobody, person or agent, can pick the raw count in
  place of the measure, or a season named the other way.
- **The rule the model remembers.** Make this a moment of its own: the view's Malloy never
  mentions valid rows, yet its SQL keeps only them. The point, in your own words: a rule written
  once in the model is applied to every query, by people and agents alike, so nobody has to
  remember it.

### 2e. A definition the data does not give

The base model names what the data already holds. Much of a model's value is defining what it
does not. The point, for you to put in your own words: the model is where the business's
definition lives, so every report, app and agent uses the same one.

- Offer two or three terms the raw data does not define, with the question tool, and "Name my
  own" as the last option. Draw them from the person's model, for instance:
  - a **region**: a group of states and provinces, such as the Pacific Northwest, from
    `state_province` codes such as `US-WA` and `CA-BC`;
  - **early, mid or late winter**, from the month of `observation_date`;
  - a **well-stocked yard**: a site with at least some number of feeders, from the site's
    `total_feeders`.
- Then ask ONE question, about the edge case that makes it a decision, with your recommendation
  first: "Is British Columbia in the Pacific Northwest?", "Is April late winter?", "How many
  feeders make a yard well stocked?".
- Write it as a dimension on the published source, with a `#(doc)` that records the decision in
  plain words ("Pacific Northwest: Washington, Oregon and British Columbia; Idaho is not in
  it."). Tag it `#(index)` if its values are words a question would name (2c, "Value search").
  Add a view that uses it, such as birds per checklist by region and season, and add both to
  "Names the tour uses". Step 3 builds on them.
- `show.url`: the model page, http://localhost:4000/default/feederwatch/index.malloy?source=<source>
- The list:
  1. Under **Dimensions**, find `<the new dimension>` and read its description.
  2. Under **Views**, click `<the new view>` to run it.
  3. In Claude Code, type *done*.

## Step 3: build a report

A report is worth building when it is about something. First, with the question tool, propose
two subjects drawn from the person's model, at least one using the term they defined in 2e, for
instance "How birds per checklist differ across your regions, season by season", and "Name my
own" as the last option. The report answers the subject they pick, and its `title` says what it
shows.

Write the working state next: `label` "Building the report, under a minute", `show.url` the
package page, `show.summary` the subject. Then write a grid report with malloy-reports: a
`.malloy` file at the package root with an `## artifact` tag, `layout="grid"`, the `title`, and
`tiles=[...]` naming two to four views that answer the subject, added to the report where the
model has none (a report with no `tiles=` loads with a warning and shows nothing). Give it a 12-column grid,
`dashboard { columns=12 }` beside the tag, and a `colspan` on each tile entry so the first layout
reads well, for instance
`## artifact { layout="grid" title="..." tiles=["overview -> by_state" { colspan=6 }, ...] } dashboard { columns=12 }`.
Without `columns`, the grid has two columns: a tile is half or full width, a smaller drag snaps
back, and Done writes nothing. Name each view the report declares for what it shows
(`top_species`, `by_state`), never the bare name of a join, dimension or measure the source
already has: a view `species` on a source with a join `species` is "Cannot redefine 'species'".
Once the file compiles, point
`show.url` at the report, which updates as you save. When it is done, show it without
`working`.

- `show.url`: http://localhost:4000/default/feederwatch/<path without .malloy>
- Before the builder, copy the report to `<name>.malloy.before` in
  `examples/intro-to-publisher/work/` (outside the package, so Publisher never reads it).
- The list (the builder keeps a draft as you go, "Draft saved", and writes the file only on
  **Done**):
  1. Click **Edit**, top right.
  2. Drag a tile's edge to resize it, or click **+ Add** for a new tile.
  3. Click **Done**, then **View code** to see the file. Then, in Claude Code, type *done*.
- When they are back, run `diff -u` on the copy and the file, show the changed lines in the
  chat, and say in one sentence what each change does, then delete the copy. If the diff is
  empty, say so plainly (the file did not change) and offer to try again, keeping the copy for
  the next diff. Never present an empty change as a result.

## Step 4: ask questions

Three parts, in this order: ask, then look under the hood once, then the logs close the step.

### 4a. Ask

Suggest three or four questions in the chat, built from the person's own model (the names in
`modeling-notes.md`), each a measure plus one or two values of the indexed dimensions, and a time
if the model has one. Check each value exists with a quick query first. You may draw ideas from
`examples/feederwatch/QUESTIONS.md`, but put the questions themselves in the chat. For instance,
the shape "How many Dark-eyed Juncos were counted at urban sites last winter?". Do not name a
place the column holds as a code (see 2c, "Value search"). The person asks one or two, theirs or
yours; answer each with malloy-analysis, stating its assumptions.

- The list, in the chat and in `show.do`:
  1. In Claude Code, type one of the questions I suggested, or your own.
  2. When you're ready to move on, in Claude Code, type *done*.

Keep the same list after each answer. When the person types *done*, go on to 4b.

For each, send one `get_context` call scoped to the person's package, one target per thing the
question needs, each value inside the dimension that holds it, for instance:

```json
[{"target_type": "measure", "search_text": "<the measure, in the question's words>"},
 {"target_type": "dimension", "search_text": "<what the value is>", "example_values": ["<value>"]},
 {"target_type": "dimension", "search_text": "<the time, if the question has one>"}]
```

If the reply says the package's search index is still being built, send the same call again in
a few seconds.

### 4b. How the answers were found

Once, after the person types *done*, explain briefly and in your own words how you found the
answers: what each search target matched, and why. Connect each match to the field's `#(doc)`
(the description they saw in step 2), and a found value to its `#(index)`, quoting the model's
lines where that helps. Make the point that the search reads those descriptions, so a clearer one
is how a plain-English question finds the right field. For example, "urban" found the stored
value `Urban` because that field is tagged `#(index)`.

### 4c. The logs, which close the step

Publisher keeps a log of every tool call when it was started with `--logs-enabled` (step 1). It
is served as a package of its own, `logs`, in an environment named `logs`. Every call you just
made is there.

Show the logs app, http://localhost:4000/environments/logs/packages/logs/index.html , with this
list:

1. Click a `get_context` call: the search targets I sent.
2. Go back, then click an `execute_query` call: the Malloy I ran.
3. Under it, read the query it ran: the source it read and how long it took. Then, in
   Claude Code, type *done*.

If the version step 1 read is older than 0.24.0, or that address answers 404
(`curl -s -o /dev/null -w '%{http_code}'`), this Publisher has no logs app; show the logs model
page instead. Older releases do not have every view main has, so list the `tool_calls` source's
views first (`get_context` scoped to the `logs` package) and name only one that exists there,
one that lists calls newest first if there is one:

- `show.url`: http://localhost:4000/logs/logs/logs.malloy?source=tool_calls
- The list:
  1. Under **Views**, click `<a view that lists the calls>` to run it.
  2. Find a `get_context` row: its `arguments` hold the search targets I sent.
  3. Find an `execute_query` row: its `arguments` hold the Malloy I ran. Then, in Claude Code,
     type *done*.

Say that every agent's search and query is recorded like this, so a person can check how an
answer was found. The rows appear within a few seconds of each call. End this message on the
list; when the person types *done*, close the step and offer step 5, not another question.

## Step 5: build a data app

Write the working state first: `label` "Building the data app, about 10 minutes", `show.url`
the package page until the app's first page exists, then the app, and `show.summary` what the
app will show. Build it with malloy-html-data-apps, on the model's views. Set the app's title,
its `<title>` and its first heading, from the data before anything else (for example "Winter birds at
feeders"), so no template's placeholder title ever shows. Read malloy-html-data-apps once the
model compiles, not before. Include a map of the US states, colored by a count, that a click on a
state filters (malloy-html-data-apps, `reference/maps.md`). It makes the app more than a
dashboard. There is no map file for Canadian provinces, so show them in a ranked table beside it.
Tell the person in one line when it is built, and check it with `?check=1` (SKILL.md, "Checking a
page yourself").

- `show.url`: the app, http://localhost:4000/environments/default/packages/feederwatch/
- Name it by its title. Its first page says what the data is in a sentence or two.
- The list:
  1. Click a state row to see that state.
  2. Click a species to see that species.
  3. Click the **ⓘ** in a chart's corner, then open "Its query: the Malloy, the SQL and the
     rows". Then, in Claude Code, type *done*.

## Step 6: decide who sees what

As in SKILL.md, "Step 6: who sees what", and `labs.md`. Curate first: `index.malloy` exports
only the sources people should use. Then the access rules (`#(authorize)`, `#(access_filter)`,
with givens). Then fix every report's import and check each report, as SKILL.md says
under "Step 6: who sees what": a report that imports only the source is denied on every query
once the source has an access rule.

Show the rules in the app, not on the model page. Today the model page cannot run a view on a
source whose rule reads a list-typed given, such as `STATES` (a fix is in progress), so in this
step never ask the person to run a view there. The app's **Viewing as** menu is the way to see
the rules.

Then show the exact location refused (SKILL.md, item 2 of the message), and show the app, with
this list:

1. In the app's **Viewing as** menu, pick an analyst role.
2. Watch the rows change: only that state's.
3. In Claude Code, type *done* when you've looked.
