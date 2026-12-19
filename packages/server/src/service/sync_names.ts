// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

export const SYNC_NAME = /^[a-z][a-z0-9_]{0,62}$/;

// A sync's `source`: one the dlt child ships, or a Python file named without a path (read from `sync.sourcesDir` at the run).
export const SYNC_SOURCE_BUILTIN = /^builtin:[a-z][a-z0-9_]*$/;
export const SYNC_SOURCE_FILE =
   /^[A-Za-z_][A-Za-z0-9_]*\.py:[A-Za-z_][A-Za-z0-9_]*$/;
