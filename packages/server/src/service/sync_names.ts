// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

export const SYNC_NAME = /^[a-z][a-z0-9_]{0,62}$/;

// Twin of IDENTIFIER in skills/dlt-sync/scripts/dlt_sync.py, which the child applies to a stream (dlt's snake_case can start with an underscore).
export const STREAM_NAME = /^[a-z_][a-z0-9_]{0,62}$/;

// Twin of MAX_COLUMNS in dlt_sync.py: the most columns a stream's declared type may name.
export const MAX_INGEST_COLUMNS = 300;

// A sync's `source`: one the dlt child ships, or a Python file named without a path (read from `sync.sourcesDir` at the run).
export const SYNC_SOURCE_BUILTIN = /^builtin:[a-z][a-z0-9_]*$/;
export const SYNC_SOURCE_FILE =
   /^[A-Za-z_][A-Za-z0-9_]*\.py:[A-Za-z_][A-Za-z0-9_]*$/;
