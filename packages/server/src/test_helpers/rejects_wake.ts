// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * bun:test preload: `await expect(promise).rejects` and `.resolves` run the event loop
 * inside the matcher until the promise settles. After an answer of a worker, that inner
 * loop can sleep although the promise has work to do, until Bun's own timer wakes it:
 * after 1 s, and later in a file after 30 s, which is longer than a test's time limit.
 * A timer that does nothing wakes it at once. Only the matcher's loop sleeps so, not a
 * plain `await`.
 */

const WAKE_MS = 10;

setInterval(() => {}, WAKE_MS).unref();
