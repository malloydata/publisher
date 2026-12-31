// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Result } from "@malloydata/malloy";
import { LAST_STAGE } from "./drill_metadata";
import { resultRoot } from "./result_records";

/** One result column's zone, and its fields' when it is a nest or a record. */
interface ColumnTimezone {
   /**
    * The zone the column's timestamps read in: `UTC` when nothing set one,
    * absent when the result does not say.
    */
   timezone?: string;
   fields?: ColumnTimezones;
}

/** Each column's {@link ColumnTimezone}, by its name in the rows. */
export type ColumnTimezones = Map<string, ColumnTimezone>;

/** A compiled result field, as much of Malloy's definition as this reads. */
interface CompiledField {
   type: string;
   name?: string;
   as?: string;
   timeframe?: string;
   queryTimezone?: string;
   fields?: CompiledField[];
   elementTypeDef?: CompiledField;
   resultMetadata?: {
      sourceField?: string;
      sourceExpression?: string;
      drillable?: boolean;
      drillExpression?: { kind: string };
   };
}

/**
 * The zone each timestamp of a result reads in, from the compiled result.
 * Malloy's stable schema carries a nest's own zone one level down only, so a
 * nest inside a nest read there would get the outer nest's.
 *
 * Read before {@link wrapWithCorrectDrillMetadata}, which rewrites the
 * expressions this reads. A column gets no zone where Malloy's result names
 * one that may not be the one its value was cut in:
 *
 * - inside a nest of more than one stage: Malloy records its first stage's
 *   zone, and a later stage can set another or lose it;
 * - inside a nest an earlier stage built, which can lose its zone;
 * - a truncated value the query only passes on, from an earlier stage or a
 *   query source, which was cut in that stage's zone, or any expression that
 *   is more than one truncation of its own;
 * - a value with no grain when a stored table answered (`stored`): the table
 *   can lose the grain of a day inside a nest.
 */
export function resultTimezones(
   result: Result,
   { stored }: { stored: boolean },
): ColumnTimezones {
   const root = resultRoot(result) as CompiledField | undefined;
   if (root === undefined) return new Map();
   return timezonesOf(
      root.fields,
      root.queryTimezone ?? "UTC",
      root.resultMetadata?.sourceField === LAST_STAGE,
      stored,
   );
}

function timezonesOf(
   fields: CompiledField[] | undefined,
   zone: string | undefined,
   laterStage: boolean,
   stored: boolean,
): ColumnTimezones {
   const zones: ColumnTimezones = new Map();
   for (const field of fields ?? []) {
      const name = field.as ?? field.name;
      if (name !== undefined)
         zones.set(name, timezoneOf(field, zone, laterStage, stored));
   }
   return zones;
}

function timezoneOf(
   field: CompiledField,
   zone: string | undefined,
   laterStage: boolean,
   stored: boolean,
): ColumnTimezone {
   // An array of scalars or of arrays reads as its element does.
   if (field.elementTypeDef && field.elementTypeDef.type !== "record_element")
      return timezoneOf(field.elementTypeDef, zone, laterStage, stored);
   if (field.fields) {
      const nest = field.resultMetadata;
      // Without metadata it is a stored record, or in a later stage maybe a
      // nest an earlier one built. A nest is `drillable` when it has one stage.
      const inside = nest
         ? nest.drillable
            ? (field.queryTimezone ?? "UTC")
            : undefined
         : laterStage
           ? undefined
           : zone;
      return { fields: timezonesOf(field.fields, inside, laterStage, stored) };
   }
   return zone === undefined || !cutHere(field, stored)
      ? {}
      : { timezone: zone };
}

/**
 * Whether the query itself cuts every truncated value the field can hold,
 * rather than passing on one already cut: Malloy says so by the truncation it
 * records, or the field's own expression does ({@link isOneCut}). A
 * live value with no grain gets its query's zone, the one an instant reads
 * in; a stored one may be a day whose grain the table lost.
 */
function cutHere(
   { timeframe, resultMetadata }: CompiledField,
   stored: boolean,
): boolean {
   if (timeframe === undefined) return !stored;
   return (
      resultMetadata?.drillExpression?.kind === "time_truncation" ||
      isOneCut(resultMetadata?.sourceExpression ?? "", timeframe)
   );
}

/**
 * Whether an expression is nothing but one truncation, `ts.day`, alone or in
 * one `max(…)` or `min(…)`. Any other, such as
 * `pick dy when c = 'x' else ts.day`, may give a value that another query cut
 * in another zone. The caller writes the expression, so the pattern has to
 * stay linear in its length.
 */
function isOneCut(expression: string, timeframe: string): boolean {
   const cut = `(?:(?:\\w+|\`[^\`]*\`)\\.)+${timeframe}`;
   return new RegExp(`^(?:${cut}|(?:max|min)\\(${cut}\\))$`).test(expression);
}
