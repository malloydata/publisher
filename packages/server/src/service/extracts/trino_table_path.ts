// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { tablePathParts } from "../quoting";

/**
 * The parts of a Trino table path (`catalog.schema.table`), each bare or in
 * double quotes, a doubled quote one quote and a dot inside quotes part of
 * the name: `"my.cat".s.t` is three parts. Empty for an absent path or one
 * Trino would not read as a name (a backtick, a stray quote, an empty part),
 * so it never counts as naming its catalog and schema.
 */
export function trinoNameParts(path: string | undefined): string[] {
   if (path === undefined) return [];
   return tablePathParts(path, "trino", { strict: true }) ?? [];
}
