<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The tour bar's progress file

The tour bar sits along the top of Publisher in the person's browser: the steps, a short
summary, and what to do now, above the Publisher page you show. You drive it by writing
`examples/intro-to-publisher/work/feederwatch/public/tour-progress.json`. Write the whole file
each time. Every field is optional, and the tour bar ignores a field it does not know.

```json
{
  "current": "model",
  "done": ["setup"],
  "show": {
    "url": "http://localhost:4000/default/feederwatch/index.malloy?source=observations",
    "summary": [
      "Your model: dimensions to slice by, measures to total, joins, views.",
      "Each description is what search reads to find a field."
    ],
    "do": [
      "Read down **Dimensions**: only the named fields, none of the raw codes from the file.",
      "Under **Views**, click `top_species_by_state`, then on the open view **<>** (Malloy) and **SQL**.",
      "In the SQL, find the `WHERE` line on `VALID`. Then, in Claude Code, type *done*."
    ],
    "rev": 2
  }
}
```

The names in it are examples: use the ones the person's model has.

## The fields

- `current`, `done`: task ids, exactly `setup`, `model`, `report`, `ask`, `app`,
  `who-sees-what`, `optimization`. When `done` holds all seven, the tour bar opens on its **All
  steps** page.
- `current` may also be `lab-break`, the stop between the labs (SKILL.md, "The break between the
  labs"). It is not a step. The tour bar then shows Lab 1's six steps checked, "Lab 1 complete"
  where "Step N of 7" is, `show.summary` and the one Your turn line, step 7 still to come, and
  its **All steps** page in front. `show.url` may be left out. For example:
  ```json
  {"current": "lab-break",
   "done": ["setup", "model", "report", "ask", "app", "who-sees-what"],
   "show": {"summary": ["You built a model, a report and a data app on it, asked it questions,",
                        "and set who sees what."],
            "do": ["When you're ready, in Claude Code type *start lab 2*."]}}
  ```
- `show.url`: the Publisher page to show, a full address on this server. Never the tour bar's own
  address.
- `show.summary`: at most two short lines, the points you just made in the chat about this page,
  cut down.
- `show.do`: the numbered list you just gave in the chat, at most three items, each one click or
  one thing to type in Claude Code. The tour bar numbers the items and reads `**bold**`, `` `code` `` and
  `*italic*`. A single string still works.
- `show.rev`: bump it to reload the page after a save changes it.
- `show.why`: one line, shown only when there is no `summary`. Write `summary` instead.
- `show.working`: write it before any task that takes more than about a minute, and leave out
  `show.do` while it is there. `label` says what and how long, `meanwhile` (optional) is one
  thing to look at while waiting, `since` is when it started, in ISO form. The tour bar shows a
  working line with the time so far in place of "Your turn". When the task is done, write the
  next page without `working`. For example:
  ```json
  {"current": "model", "done": ["setup"],
   "show": {"url": "http://localhost:4000/default/feederwatch/feederwatch.malloy?view=code",
            "summary": ["I'm building the model into `feederwatch.malloy`. Watch the code fill in as I save.",
                        "This file is private, so its **Model** tab points to `index.malloy`, which says which sources people and agents may query."],
            "working": {"label": "Building the model, about 5 minutes",
                        "meanwhile": "Open data/species.parquet and data/sites.parquet to see the other two tables.",
                        "since": "2026-12-11T15:04:00Z"},
            "rev": 3}}
  ```

The tour bar has two tabs the person can switch between: **This step** (the page at `show.url`)
and **All steps** (every step, its goal and the pages shown in it).
