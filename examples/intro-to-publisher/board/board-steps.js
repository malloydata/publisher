// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// The tour board's data: the tasks of the intro to Publisher and the progress file the agent
// writes. board.js reads only this file. There is no answer key, and the board expects no
// particular source, field or given name.

export const TOUR = {
  // Where the person's package is served. The page reads these from its own address first.
  environment: 'default',
  package: 'feederwatch',

  // Seconds between reads of GET /api/v0/status, for the compile-error banner.
  statusPollSeconds: 3,
  // The banner shows only when the status still reports the failure this many seconds after it
  // first did, with no clean read between. A save that fails and is fixed by the next save never
  // shows it.
  statusFailureSeconds: 8,

  // The progress file. The agent writes it into the package's public/ folder, and the board
  // fetches it beside itself. Every key is optional, and any other key is ignored:
  //   {
  //     "current": "how-built",                 the task in progress
  //     "done": ["setup", "build-app"],         the tasks finished
  //     "show": {                               the Publisher page to show in the frame
  //       "url": "http://localhost:4000/default/feederwatch/index.malloy?source=checklists",
  //       "why": "...",                         one line: why this page matters now
  //       "summary": ["...", "..."],            up to 3 short lines; shown instead of `why`
  //       "do": "...",                          one line: what the person does now
  //       "rev": 2                              bump to reload the same page after a save
  //     },
  //     "query": { "rev", "title", "model", "malloy" },     the query card
  //     "trace": { "rev", "question", "targets", "matches", "malloy", "answer" },
  //                                             how an agent answered one question
  //     "page": "frame"                         the board page in front: frame, how-it-works,
  //                                             query, trace or overview
  //   }
  // show.url must be on this server; any other address is only linked. In watch mode, writing
  // the file sends a `changed` event and the board re-reads it at once; the poll covers a server
  // without watch mode.
  progressFile: 'tour-progress.json',
  progressPollSeconds: 3,

  // The tasks, in order. Each matches a step in labs.md; `lab` groups them in the step bar, and
  // `goal` is the step's one line on the board's overview. A task done, or current, marks every
  // task before it done.
  tasks: [
    { id: 'setup', title: 'Set up', goal: 'Your own package, served by Publisher on your laptop.', lab: 1 },
    { id: 'build-app', title: 'Build a data app', goal: 'A model of the bird counts, and an app you click through.', lab: 1 },
    { id: 'how-built', title: 'How it was built', goal: 'What is behind the app: the files, the model, the queries.', lab: 1 },
    { id: 'ask', title: 'Ask it things', goal: 'Plain-language answers from your model.', lab: 1 },
    { id: 'who-sees-what', title: 'Who sees what', goal: 'Each person sees only what they should.', lab: 1 },
    { id: 'optimization', title: 'Walk through a real optimization', goal: 'How an agent made answers more often right and queries faster.', lab: 2 },
  ],
}
