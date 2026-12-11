<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# The board's progress file

You drive the board by writing
`examples/intro-to-publisher/work/feederwatch/public/tour-progress.json`. Write the whole file
each time. Every field is optional. The board ignores a field it does not know, and a file with
only `current`, `done` and `show` still works.

```json
{
  "current": "how-built",
  "done": ["setup", "build-app"],
  "show": {
    "url": "http://localhost:4000/default/feederwatch/index.malloy?source=observations",
    "why": "One line: why this page matters now.",
    "summary": [
      "Each tile of your app is one query on the model.",
      "The model adds the joins and the rule about which counts are kept."
    ],
    "do": "Click a state row in the app, then come back to Claude Code.",
    "rev": 2
  },
  "query": {
    "rev": 1,
    "title": "Birds counted by state",
    "model": "index.malloy",
    "malloy": "run: <source> -> { group_by: <dimension>; aggregate: <measure> }"
  },
  "trace": {
    "rev": 1,
    "question": "How many birds were counted in New York?",
    "targets": [
      { "type": "measure", "text": "birds counted" },
      { "type": "dimension", "text": "state", "values": ["NY"] }
    ],
    "matches": [
      { "kind": "measure", "name": "<measure>", "source": "<source>", "doc": "<its description>" },
      { "kind": "dimension", "name": "<dimension>", "source": "<source>", "value": "US-NY" }
    ],
    "malloy": "run: <source> -> { where: <dimension> = 'US-NY'; aggregate: <measure> }",
    "answer": "One line, such as: 1.2 million birds on 13,000 checklists."
  },
  "page": "query"
}
```

Use the names your model and `get_context` return in place of the `<...>` ones.

## The fields

- `current`, `done`: task ids, exactly `setup`, `build-app`, `how-built`, `ask`,
  `who-sees-what`, `optimization`. When `done` holds all six, the board opens on the overview.
- `show.url`: the Publisher page for the frame, a full address on this server. `why` is one line
  on why it matters now; the board shows it only when there is no `summary`.
- `show.summary`: up to three short lines, the points you just made in the chat about this page,
  cut down. `show.do`: one line, what the person does now. Write both every time you show a page.
  The board puts them in its header, under the step bar.
- `show.rev`: bump it to reload the frame after a save changes the page.
- `query`: the board's query page. It shows the Malloy as written, the SQL Publisher ran for it
  (with the source's access rules in it), and the answer, and the person can edit the Malloy and
  press Run. `model` is a path in the person's package, usually `index.malloy`. The board runs
  the query itself, with no givens, so first check it compiles and runs against that model with
  `execute_query`. Bump `query.rev` to make the board run it again, for example after a model
  change.
- `trace`: the board's "How an agent answers" page: the question, the search targets, what
  matched in the model, the query, the SQL it ran (the board runs it) and the answer. `targets` are
  the targets you sent to `get_context`: `type` is its `target_type`, `text` its `search_text`,
  `values` its `example_values`. `matches` are the entities you used from the reply: `kind` is
  the entity type, with `doc` (its description) or `value` (the value it matched). Bump
  `trace.rev` when you change it.
- `page`: which page is in front: `"frame"` (the default, `show.url`), `"how-it-works"`,
  `"query"`, `"trace"` or `"overview"`. The person can also open each from the board's tabs.
