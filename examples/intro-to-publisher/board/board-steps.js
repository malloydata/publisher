// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// The tour bar's data: the steps of the intro to Publisher and the progress file the agent
// writes. This file is the one home of the step list; the intro-to-publisher skill uses exactly
// these ids. There is no answer key, and the tour bar expects no particular source, field or
// given name.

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

  // The progress file. The agent writes it into the package's public/ folder, and the tour bar
  // fetches it beside itself. Every key is optional, and any other key is ignored (an older
  // file's `page`, `query` and `trace` included):
  //   {
  //     "current": "model",                     the step in progress, or "lab-break"
  //                                             (below) between the labs
  //     "done": ["setup"],                      the steps finished
  //     "show": {                               the Publisher page to show under the bar
  //       "url": "http://localhost:4000/default/feederwatch/feederwatch.malloy",
  //       "summary": ["...", "..."],            up to 2 short lines: what the agent just said
  //       "why": "...",                         one line, shown only when there is no summary
  //       "do": ["...", "..."],                 up to 3 numbered actions, each one click or one
  //                                             thing to say; a single string also works
  //       "working": {                          while the agent builds; replaces Your turn
  //         "label": "Building the model, about 5 minutes",
  //         "meanwhile": "...",                 optional, one line
  //         "since": "2026-12-11T09:30:00Z"     when it began; the bar counts up from it
  //       },
  //       "rev": 2                              bump to reload the same page after a save
  //     }
  //   }
  // show.url must be on this server; any other address is only linked. In watch mode, writing
  // the file sends a `changed` event and the tour bar re-reads it at once; the poll covers a
  // server without watch mode.
  progressFile: 'tour-progress.json',
  progressPollSeconds: 3,

  // The steps, in order. Each matches a step in labs.md; `lab` groups them in the step strip,
  // and `goal` is the step's one line. A step done, or current, marks every step before it done.
  tasks: [
    { id: 'setup', title: 'Set up', goal: 'Your own package, served by Publisher on your laptop.', lab: 1 },
    { id: 'model', title: 'Model the data', goal: 'From raw bird counts to a model: dimensions, measures, joins and views.', lab: 1 },
    { id: 'report', title: 'Build a report', goal: 'A dashboard on the model, which you can edit and save.', lab: 1 },
    { id: 'ask', title: 'Ask questions', goal: 'Answers in plain words, and the log of how the agent found them.', lab: 1 },
    { id: 'app', title: 'Build a data app', goal: 'A web page of your own on the same views.', lab: 1 },
    { id: 'who-sees-what', title: 'Decide who sees what', goal: 'Each person sees only what they should.', lab: 1 },
    { id: 'optimization', title: 'Walk through a real optimization', goal: 'A recording: one question made right, one slow query made fast.', lab: 2 },
  ],

  // The stop between the labs. With `current` set to this id, every step of `lab` is done, the
  // next step is still to come, `title` stands where "Step N of 7" does, and All steps is in
  // front. It is not a step: it has no number and no dot in the strip.
  labBreak: { id: 'lab-break', lab: 1, title: 'Lab 1 complete', goal: 'A good place for a break. Lab 2 is next.' },
}
