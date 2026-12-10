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

  // The progress file. The agent writes it into the package's public/ folder, and the board
  // fetches it beside itself:
  //   {
  //     "current": "how-built",                 the task in progress
  //     "done": ["setup", "build-app"],         the tasks finished
  //     "note": "...",                          one line under the current task
  //     "show": {                               the Publisher page to show in the frame
  //       "url": "http://localhost:4000/default/feederwatch/index.malloy?source=checklists",
  //       "why": "...",                         one line: why this page matters now
  //       "rev": 2                              bump to reload the same page after a save
  //     },
  //     "summary": "..."                        a step's checkpoint or a lab's summary
  //   }
  // Every key is optional. show.url must be on this server; any other address is only linked.
  // In watch mode, writing the file sends a `changed` event and the board re-reads it at once;
  // the poll covers a server without watch mode.
  progressFile: 'tour-progress.json',
  progressPollSeconds: 3,

  // The tasks, in order. Each matches a step in labs.md. A task done, or current, marks every
  // task before it done.
  tasks: [
    { id: 'setup', title: 'Set up', step: 1 },
    { id: 'build-app', title: 'Build a data app on the data', step: 2 },
    { id: 'how-built', title: 'See how it was built', step: 3 },
    { id: 'ask', title: 'Ask it things', step: 4 },
    { id: 'who-sees-what', title: 'Decide who sees what', step: 5 },
    { id: 'check-with-agent', title: 'Check it with an agent', step: 6 },
    { id: 'make-fast', title: 'Make it fast', step: 7 },
  ],
}
