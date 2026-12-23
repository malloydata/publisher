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
 *   query source, which was cut in that stage's zone, or an expression that
 *   may pass one on.
 */
export function resultTimezones(result: Result): ColumnTimezones {
   const root = resultRoot(result) as CompiledField | undefined;
   if (root === undefined) return new Map();
   return timezonesOf(
      root.fields,
      root.queryTimezone ?? "UTC",
      root.resultMetadata?.sourceField === LAST_STAGE,
   );
}

function timezonesOf(
   fields: CompiledField[] | undefined,
   zone: string | undefined,
   laterStage: boolean,
): ColumnTimezones {
   const zones: ColumnTimezones = new Map();
   for (const field of fields ?? []) {
      const name = field.as ?? field.name;
      if (name !== undefined)
         zones.set(name, timezoneOf(field, zone, laterStage));
   }
   return zones;
}

function timezoneOf(
   field: CompiledField,
   zone: string | undefined,
   laterStage: boolean,
): ColumnTimezone {
   // An array of scalars or of arrays reads as its element does.
   if (field.elementTypeDef && field.elementTypeDef.type !== "record_element")
      return timezoneOf(field.elementTypeDef, zone, laterStage);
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
      return { fields: timezonesOf(field.fields, inside, laterStage) };
   }
   return zone === undefined || !cutHere(field) ? {} : { timezone: zone };
}

/**
 * Whether the query itself cuts every truncated value the field can hold,
 * rather than passing on one already cut: Malloy says so by the truncation it
 * records, or the field's own expression does ({@link cutsEveryValue}). A
 * value with no grain is an instant, never cut.
 */
function cutHere({ timeframe, resultMetadata }: CompiledField): boolean {
   if (timeframe === undefined) return true;
   return (
      resultMetadata?.drillExpression?.kind === "time_truncation" ||
      cutsEveryValue(resultMetadata?.sourceExpression ?? "", timeframe)
   );
}

/**
 * Whether an expression's value always comes from its own `.day`: it has one,
 * and names nothing else a value can come from. `pick dy when c = 'x' else
 * ts.day` can give a `dy` that another query cut in another zone, so no one
 * zone is right for it. It reads the text Malloy keeps, so it says no to
 * what it cannot follow, and the zone is then left out.
 */
function cutsEveryValue(expression: string, timeframe: string): boolean {
   const cut = new RegExp(
      `(?:\\w+\\s*\\.\\s*)*\\w+\\s*\\.\\s*${timeframe}\\b`,
      "g",
   );
   const call = new RegExp(
      `((?:\\w+\\.)*)\\w*\\(([^()]*)\\)(\\s*\\.\\s*${timeframe}\\b)?`,
      "g",
   );
   // A quoted name is a name (`day` in quotes is a field), and a string,
   // a `where:`, a `when` condition or a literal is no value of this one.
   let rest = expression
      .replace(/`[^`]*`/g, "name_")
      .replace(/'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"|\{[^{}]*\}/g, " ");
   let cuts = false;
   for (let before = ""; before !== rest; ) {
      before = rest;
      rest = rest.replace(call, (_, path: string, inner: string, own) => {
         cuts ||= own !== undefined;
         return own === undefined ? ` ${path} ${inner} ` : " ";
      });
   }
   rest = rest
      .replace(/\bwhen\b[\s\S]*?(?=\bpick\b|\belse\b|$)/g, " ")
      .replace(cut, () => {
         cuts = true;
         return " ";
      })
      .replace(/@[\w:.-]+|\b\d+(?:\.\d+)?\s*[a-z]*/g, " ")
      .replace(/\b(?:pick|else|null)\b/g, " ");
   return cuts && !/\w/.test(rest);
}
