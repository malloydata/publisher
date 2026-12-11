<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Steps 2 to 6, page by page

Each part below is one page shown on the tour bar and one message in the chat. Each message
gives the person a numbered list, one click or one thing to type per item, ending with "Type
*skip this* in Claude Code to move on." Anything the person can do in Publisher is a click,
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
  3. Close it with the **×**, top right.

### 2b. The starter model

- `show.url`: the package page, http://localhost:4000/default/feederwatch
- Say: this is where we start. One source over the file, and one count of rows. A source is
  one table as the model describes it. Next, I build the model into this same file.
- The list:
  1. Under **Models**, click `feederwatch.malloy`.
  2. Read the code: one `source:` and a count of rows.
  3. In Claude Code, type *build it* when you have read it.
- If the package page lists only `index.malloy`, show
  http://localhost:4000/default/feederwatch/feederwatch.malloy?view=code instead, and drop item 1.

### 2c. Build the model, while the person watches

Before you start, write the working state (SKILL.md, "Update the tour bar"):

- `show.url`: http://localhost:4000/default/feederwatch/feederwatch.malloy?view=code . In watch
  mode the code view reloads on each save, so the person watches the file fill in. This file is
  private, so its page is for code only: never point the person at its **Model** button.
- `show.summary`: "I'm building the model into feederwatch.malloy." and "Watch the code fill in
  as I save."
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
`feederwatch.malloy` (a private file, whose **Model** button is an error page). Give the plain
words, the four fields by name and the `#(doc)` lines above in the chat as you show this page.
The names below are the ones you wrote in `modeling-notes.md`.

- `show.url`: the model page, http://localhost:4000/default/feederwatch/index.malloy?source=<source>
- `show.summary`, for example: "Dimensions slice, measures total, joins connect tables, views
  are saved queries." and "Each field's description is what a search reads to find it."
- The list:
  1. Under **Views**, click `<the nested view>` to run it.
  2. On the open view, click the **<>** (Malloy) button, then **SQL**.
  3. Click `feederwatch` in the path at the top, then under **Models** click the model file, or
     in Claude Code type *next* and I'll open it.
- If the open view has no **SQL** button, paste the view's Malloy and the SQL's real line count
  in the chat instead.
- On the model file (clicked, or on *next*, show
  http://localhost:4000/default/feederwatch/feederwatch.malloy?view=code), give the list: "1.
  Find `<the computed dimension>`, `<the ratio measure>` and `<the join>`. 2. Read the `#(doc)`
  line above each."

## Step 3: build a report

Write the working state first: `label` "Building the report, about 2 minutes", `show.url` the
package page, `show.summary` what the report will show. Then write a grid report with
malloy-reports: a `.malloy` file at the package root with an `## artifact` tag,
`layout="grid"`, a `title`, and `tiles=[...]` naming two to four of the model's views (a report
with no `tiles=` loads with a warning and shows nothing). Once the file compiles, point
`show.url` at the report, which updates as you save. When it is done, show it without
`working`.

- `show.url`: http://localhost:4000/default/feederwatch/<path without .malloy>
- Before the builder, copy the report to `<name>.malloy.before` in
  `examples/intro-to-publisher/work/` (outside the package, so Publisher never reads it).
- The list (the builder keeps a draft as you go, "Draft saved", and writes the file only on
  **Done**):
  1. Click **Edit**, top right.
  2. Drag a tile's edge to resize it, or click **+ Add** for a new tile.
  3. Click **Done**, then **View code** to see the file.
- When they are back, run `diff -u` on the copy and the file, show the changed lines in the
  chat, and say in one sentence what each change does. Delete the copy.

## Step 4: ask questions

### 4a. The question

Compose a suggested question from the person's own model (the names in `modeling-notes.md`): a
measure, plus one or two values of the indexed dimensions, and a time if the model has one.
Check each value exists with a quick query first. State the question in plain words, then answer
it with malloy-analysis. For instance, the shape "How many Dark-eyed Juncos were counted at urban
sites last winter?": a measure (birds counted), two values (a species, a place type), and a
season. Do not name a place the column holds as a code (see 2c, "Value search").

Send one `get_context` call, scoped to the person's package, with one target per thing the
question needs, each value inside the dimension that holds it:

```json
[{"target_type": "measure", "search_text": "<the measure, in the question's words>"},
 {"target_type": "dimension", "search_text": "<what the first value is>", "example_values": ["<value>"]},
 {"target_type": "dimension", "search_text": "<what the second value is>", "example_values": ["<value>"]},
 {"target_type": "dimension", "search_text": "<the time, if the question has one>"}]
```

Each value should come back on the indexed dimension that holds it. If one does not, say so: it
is what step 2 built the index for.

If the reply says the package's search index is still being built, send the same call again in
a few seconds. Run the query on the model's source with `execute_query`, and give the answer.

Then **stop and explain the search**, before anything else:

1. The assumptions the answer made (a definition, which season "last winter" is), one line each.
2. One numbered line per search target you sent (one for the measure, one per dimension, each
   value inside the dimension that holds it): what it matched, and for a value, the stored value
   found. Under each, quote the person's own lines that made it match, as a short Malloy block
   copied from their file: the field's `#(doc)` line, which you call "the description you saw in
   step 2", and its declaration, plus its `#(index)` line when a value was found. For instance:

   ```malloy
   #(index)
   #(doc) Housing density around the count site: Rural, Rural/suburban, Suburban or Urban.
   housing_density is sites.housing_density_label
   ```

   "Found the stored value `Urban` because the field is tagged `#(index)`."
3. Close with one plain point: the search reads your `#(doc)` lines, so a clearer description is
   how a plain-English question finds the right field. If a question finds the wrong one,
   improve its `#(doc)`.

### 4b. Find both calls in the logs

Publisher keeps a log of every tool call when it was started with `--logs-enabled` (step 1). It
is served as a package of its own, `logs`, in an environment named `logs`.

Show the logs app, http://localhost:4000/environments/logs/packages/logs/index.html , with this
list:

1. Click the newest `get_context` call: the search targets I sent.
2. Go back, then click the newest `execute_query` call: the Malloy I ran.
3. Under it, read the query it ran: the source it read and how long it took.

If that address answers 404 (`curl -s -o /dev/null -w '%{http_code}'`), this Publisher has no
logs app; show the logs model page instead:

- `show.url`: http://localhost:4000/logs/logs/logs.malloy?source=tool_calls
- The list:
  1. Under **Views**, click `recent`: the newest calls, first.
  2. Find the `get_context` row: its `arguments` hold the search targets I sent.
  3. Find the `execute_query` row: its `arguments` hold the Malloy I ran.
- Say: every agent's search and query is recorded like this, so a person can check how an
  answer was found.

The rows appear within a few seconds of each call.

## Step 5: build a data app

Write the working state first: `label` "Building the data app, about 10 minutes", `show.url`
the package page until the app's first page exists, then the app, and `show.summary` what the
app will show. Build it with malloy-html-data-apps, on the model's views. Set the app's title,
its `<title>` and its first heading, from the data before anything else (for example "Winter birds at
feeders"), so no template's placeholder title ever shows. Read malloy-html-data-apps once the
model compiles, not before. Tell the person in one line when it is built, and check it with
`?check=1` (SKILL.md, "Checking a page yourself").

- `show.url`: the app, http://localhost:4000/environments/default/packages/feederwatch/
- Name it by its title. Its first page says what the data is in a sentence or two.
- The list:
  1. Click a state row to see that state.
  2. Click a species to see that species.
  3. Click the **ⓘ** in a chart's corner, then open "Its query: the Malloy, the SQL and the
     rows".

## Step 6: decide who sees what

As in SKILL.md, "Step 6: who sees what", and `labs.md`. Curate first: `index.malloy` exports
only the sources people should use. Then the access rules (`#(authorize)`, `#(access_filter)`,
with givens). Each page shown, the package page, a model page or the app as one person, gets its
numbered list. For the app as two people:

1. In the app's **Viewing as** menu, pick an analyst.
2. In the same menu, pick a coordinator.
3. Compare the rows: the app is the same; the model decides what each sees.
