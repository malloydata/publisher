// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** Whether the server's start is under way, for every adapter that answers. */

let starting = false;

/**
 * True from here until the start is done or has failed. A server told to stop
 * before that is still starting: the API and the MCP tools answer 503 `SERVER_STARTING` and do not wait.
 */
export function markStarting(): void {
   starting = true;
}

/** The start is done, or it has failed. */
export function startEnded(): void {
   starting = false;
}

export function isStarting(): boolean {
   return starting;
}
