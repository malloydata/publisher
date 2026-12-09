// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT
//
// The tour board's data: the tasks of the intro to Publisher, the progress file the skill writes,
// and what Publisher can observe for each task. board.js reads only this file. There is no answer
// key: the person's model is the only model, and the board shows it as it is.

export const TOUR = {
  // Where the person's package is served. The page also reads these from its own address.
  environment: 'default',
  package: 'feederwatch',

  // Each model is tried in order; the first that Publisher answers is the one the board reads.
  // index.malloy is the published surface; the scaffolder writes one that exports its starter source.
  models: ['index.malloy', 'feederwatch.malloy'],

  // Seconds between reads of GET /api/v0/status, for the compile-error banner.
  statusPollSeconds: 1,

  // The progress file. The skill writes it into the package's public/ folder at the start and end
  // of every task, so the page fetches it beside itself:
  //   { "current": "how-built", "done": ["setup", "build-app"], "note": "...",
  //     "personas": [{ "label": "...", "givens": { ... } }] }
  // `current` is the task in progress, `done` lists finished tasks, `note` is one line shown under
  // the current task. `personas` are the people the person chose to look as, each with the givens
  // their request carries; the board offers them once the model declares givens. Every key is
  // optional. In watch mode, writing the file reloads the page; the poll covers a server without
  // watch mode.
  progressFile: 'tour-progress.json',
  progressPollSeconds: 3,

  // The model panel runs each published source's measures once per load, as the current persona.
  // At most measuresPerSource are run; the first tilesPerSource of them, in model order, show as
  // big numbers. The rest are under the source's Details.
  measuresPerSource: 6,
  tilesPerSource: 4,

  // The tasks, in order. Each matches a step in labs.md. `observe` is what Publisher can show for
  // the task to count as done without the progress file; a task with none waits for the file.
  // A task done also marks every task before it done. The file's current task stays "now" until
  // the file lists it as done.
  //   modelLoaded: Publisher answers a model for the package
  //   givens: the published model declares givens
  //   file: this file exists under the package's public/
  //   buildPlan: Publisher's build plan for the package lists something to store
  tasks: [
    { id: 'setup', title: 'Set up', step: 1, observe: { modelLoaded: true } },
    { id: 'build-app', title: 'Build a data app on the data', step: 2, observe: { file: 'index.html' } },
    { id: 'how-built', title: 'See how it was built', step: 3 },
    { id: 'ask', title: 'Ask it things', step: 4 },
    { id: 'who-sees-what', title: 'Decide who sees what', step: 5, observe: { givens: true } },
    { id: 'check-with-agent', title: 'Check it with an agent', step: 6 },
    { id: 'make-fast', title: 'Make it fast', step: 7, observe: { buildPlan: true } },
  ],
}
