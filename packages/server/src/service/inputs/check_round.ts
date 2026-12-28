// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What one check of a connection reads, and in which order. Pure.
 */

import type { NeededColumn } from "./judge";
import type { InputName } from "./read_inputs";

/** Tells two inputs of one connection apart. */
export const inputOf = ({ kind, asked }: InputName): string =>
   `${kind}:${asked}`;

export const columnKey = ({ name, nativeType }: NeededColumn): string =>
   JSON.stringify([name, nativeType]);

/**
 * One read that serves both `a` and `b`, which name one input: it looks for the
 * columns of either, and may start a warehouse where either may.
 */
export function joined(a: InputName, b: InputName): InputName {
   const columns = new Map(
      [...(a.columns ?? []), ...(b.columns ?? [])].map((c) => [
         columnKey(c),
         c,
      ]),
   );
   return {
      connectionName: a.connectionName,
      kind: a.kind,
      asked: a.asked,
      ...(columns.size > 0 ? { columns: [...columns.values()] } : {}),
      ...(a.mayWakeCompute || b.mayWakeCompute ? { mayWakeCompute: true } : {}),
   };
}

/** Whether a check that reads `read` tells all that `wanted` asks of that input. */
export const serves = (read: InputName, wanted: InputName): boolean =>
   (!wanted.mayWakeCompute || read.mayWakeCompute === true) &&
   (wanted.columns ?? []).every((want) =>
      read.columns?.some((c) => columnKey(c) === columnKey(want)),
   );

/**
 * The inputs of a connection that its next check reads, each once and
 * {@link joined} over all who name it: first those
 * a caller waits for, then the broken ones, which may have been repaired, then
 * the others in use, which are those read since the last check started. Within
 * each part, one never checked comes first, then the one checked longest ago,
 * so a check cut short leaves out what is needed least. An input nobody reads
 * is in none of the three.
 */
export function roundInputs(
   parts: {
      waitedFor: Iterable<InputName>;
      broken: Iterable<InputName>;
      inUse: Iterable<InputName>;
   },
   checkedAt: (input: InputName) => Date | undefined,
): InputName[] {
   const age = (input: InputName) => checkedAt(input)?.getTime() ?? -Infinity;
   const round = new Map<string, InputName>();
   for (const part of [parts.waitedFor, parts.broken, parts.inUse]) {
      for (const input of [...part].sort((a, b) =>
         age(a) < age(b) ? -1 : age(a) > age(b) ? 1 : 0,
      )) {
         const key = inputOf(input);
         const same = round.get(key);
         round.set(key, same ? joined(same, input) : input);
      }
   }
   return [...round.values()];
}
