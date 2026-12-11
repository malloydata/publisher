<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Step 3, stop by stop

Step 3 has four stops. Each is one message in the chat and one page on the board, and each ends
with "Next stop?" as a choice with the question tool. With every page you show, write
`show.summary` and `show.do` (see `board.md`). The addresses below are for a package named
`feederwatch` in the `default` environment, on port 4000.

Before the first stop, read the server's version yourself:
`curl -s http://localhost:4000/api/v0/status | jq -r .version`. The Console's code view
(`?view=code`) exists from 0.23.1. On an older version, show code as lines in the chat instead,
and do not mention the code view.

## 1. How it works

Write `page: "how-it-works"`, with `show.url` on the package page,
http://localhost:4000/default/feederwatch . Then walk the four layers, one or two lines each,
naming the person's own files and sources with full paths:

1. **The raw tables:** the files in `data/`, and what one row of each is.
2. **The model:** the `.malloy` files. Some sources read a table as it is. The sources
   `index.malloy` exports add what the data does not say on its own: the joins between tables,
   the measures, and rules such as which counts are kept.
3. **A query:** asks a source for groups and totals. Publisher compiles it to SQL and the
   database runs it.
4. **The app and reports:** each chart or table is one such query. The app sends its queries to
   Publisher, and the ⓘ on a tile shows how it is made.

Ask first, with the question tool, which way to walk: "From the data up" (recommended) or "From
the app down" (the same four layers in reverse, starting from a tile the person clicked).

## 2. Malloy beside SQL

Pick one tile of the person's app whose query uses something the model supplies: a join, a
filter the source applies, or a derived field. Find its query in the app's code in `public/` or
in a report. Run it with `execute_query` against the published model, so you know it works, and
compile it once with `compile_model` to read its SQL yourself.

Write `query` (a `title` in plain words, `model: "index.malloy"`, the Malloy, a new `rev`) and
`page: "query"`. In the chat, say what the Malloy asks for in one or two lines, then name the SQL
lines the query did not write: "the `LEFT JOIN` comes from the model's join to sites", "this
`WHERE` is the model's rule that keeps only reviewed counts", "this `CASE` is the season
dimension". `show.do`: "Change the Malloy, for example group by another field, and press Run."

## 3. One definition, used everywhere

Name the measure or dimension behind that tile, and where it is defined.

- On 0.23.1 or later, show its code in the frame (`page: "frame"`):
  `http://localhost:4000/default/feederwatch/<file>.malloy?view=code&source=<source>`.
- Otherwise show the model page,
  `http://localhost:4000/default/feederwatch/index.malloy?source=<source>`, and paste the few
  lines in the chat with the file's full path, saying what each part does.

Say that every app tile, report and agent answer that uses it gets the same definition. Say where
the assumptions are recorded: each field's description, which the model page shows, and "Open
decisions" in `modeling-notes.md`. Each definition is a choice, and the person can ask to change
any of them.

Then offer a live change with the question tool, for example "Let unchecked counts back in, and
watch the numbers move" and "No, next stop". Only on a yes:

1. Say which lines you will change, and save the change. Check `get_status` shows no stale entry
   for the package.
2. Bump `query.rev` and `show.rev`, so the query page and the frame run again. Say which numbers
   moved and by how much, and where to look: the query page, the app.
3. Put the lines back exactly as they were, save, bump both `rev`s again, and say the numbers are
   back. If the person asks to keep the change, keep it and record it under "Open decisions" in
   `modeling-notes.md`.

## 4. Built on top

Optional. Ask first with the question tool: "Build a small report on top" or "Skip to step 4".
On a yes:

1. Add two or three views to a published source, then a small report over them: a `.malloy` file
   at the package root with an `## artifact` tag and `layout=grid`, following the malloy-reports
   skill. Save in an order where every save compiles, and check the report compiles
   (`compile_model` at scope `package`).
2. Show it in the Console: `http://localhost:4000/default/feederwatch/<path without .malloy>`.
   Say what each tile shows, in one line each.
3. Offer the report builder. On a yes, copy the report file to `<name>.malloy.before` in
   `examples/intro-to-publisher/work/` (outside the package, so Publisher never reads it), then
   show `…/<path without .malloy>?edit`, with `show.do`: "Drag or resize a tile, press Save, then
   come back to Claude Code."
4. When they are back, show what changed in the file. On 0.23.1 or later, show the report's code
   view (`?view=code`). Otherwise run `diff -u` on the copy and the file, and show the changed
   lines in the chat. Say in one sentence what the builder wrote: which lines it changed, and
   what each change does. Delete the copy.
