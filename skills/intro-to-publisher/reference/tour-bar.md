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
      "Under **Views**, click `top_species_by_state` to run it.",
      "On the open view, click the **<>** (Malloy) button, then **SQL**.",
      "Say *show me the file*, and I open the whole model file."
    ],
    "rev": 2
  }
}
```

## The fields

- `current`, `done`: task ids, exactly `setup`, `model`, `report`, `ask`, `app`,
  `who-sees-what`, `optimization`. When `done` holds all seven, the tour bar opens on its **All
  steps** page.
- `show.url`: the Publisher page to show, a full address on this server. Never the tour bar's own
  address.
- `show.summary`: at most two short lines, the points you just made in the chat about this page,
  cut down.
- `show.do`: the numbered list you just gave in the chat, at most three items, each one click or
  one thing to say. The tour bar numbers the items and reads `**bold**`, `` `code` `` and
  `*italic*`. A single string still works.
- `show.rev`: bump it to reload the page after a save changes it.
- `show.why`: one line, shown only when there is no `summary`. Write `summary` instead.

The tour bar has two tabs the person can switch between: **This step** (the page at `show.url`)
and **All steps** (every step, its goal and the pages shown in it). It also has "Open in new
tab".
