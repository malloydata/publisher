// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// `_columns` on an execute_query answer: what each column IS, read once from
// the result's schema so an agent need not decode `_meta.schema` and its
// annotation strings to learn it. Flat rows lose it on the way to JSON: a date
// is a string, a bigint may be a string or a number, a revenue is a bare
// number with nothing saying it is money, and a timestamp is UTC text with
// nothing saying which zone it should be read in.

import { Tag } from "@malloydata/malloy-tag";
import type * as Malloy from "@malloydata/malloy-interfaces";
import {
   hasEnvReference,
   MAX_ANNOTATION_CHARS,
   motlyAnnotations,
   motlyTag,
   parseBounded,
   tagText,
} from "../service/core/annotations/motly";
import type { ModelQueryResults } from "../service/query/model_serving";
import { routeOfNote } from "../service/core/annotations/annotation_reader";
import {
   createEventLoopYielder,
   type EventLoopYielder,
} from "../service/core/event_loop_yield";

/** The zone each timestamp column of a result reads in, by column name. */
export type ColumnTimezones = NonNullable<ModelQueryResults["timezones"]>;
type ColumnTimezone = NonNullable<ReturnType<ColumnTimezones["get"]>>;

/** One column of a result, as `_columns` lists it. */
export interface ResultColumn {
   name: string;
   /**
    * `string`, `number`, `boolean`, `date`, `timestamp`, `timestamptz`,
    * `json`, `sql_native`, `array` or `record`. A nest is an `array` of
    * records, with `fields`. A column that fails to read keeps its bare
    * schema kind (`number`), with nothing else; `unknown` only when that
    * kind is itself unreadable.
    */
   type: string;
   /** Numbers: `integer`, `decimal` or `bigint`. A bigint past 2^53 is a string in `rows`. */
   subtype?: string;
   /** A `sql_native` column: the database's own type (`inet`), when known. */
   sql_type?: string;
   /**
    * A truncated date or timestamp: its grain (`month`). The value in `rows`
    * is still a full date or timestamp, at the start of that period.
    */
   timeframe?: string;
   /** The label the model or query gives the column (`# label="Revenue"`). */
   label?: string;
   /** True for an aggregate (`aggregate:`, a measure, a calculation); absent for a grouping or a nest. */
   measure?: true;
   /**
    * The display format the model or query declares, as its tag spells it:
    * `currency`, `currency = usd0k`, `percent`, `number = "#,##0.0"`,
    * `duration = minutes`. Absent when it declares none, which means show the
    * number as it is, or one longer than 1,000 characters.
    */
   format?: string;
   /**
    * Timestamps only: the zone the value's wall clock reads in, from the
    * query's `timezone:` or a nest's own; `UTC` when none is set. Absent
    * means only that it is not known: the result does not say
    * (service/query/result_timezones.ts). `rows` carry the
    * instant as UTC either way.
    */
   timezone?: string;
   /** A record's fields, or the fields of each record in an array of records (a nest). */
   fields?: ResultColumn[];
   /** An array of scalars: the element's type. */
   element?: Omit<ResultColumn, "name">;
}

/**
 * The tag properties that set how one value displays: the renderer's cell
 * formats, in the order it checks them. The renderer applies the first one a
 * tag has, so a column tagged both `# percent` and `# currency` shows as
 * currency.
 */
const FORMAT_PROPERTIES = [
   "currency",
   "percent",
   "duration",
   "number",
] as const;

type Annotations = Malloy.Annotation[] | undefined;

const lines = (annotations: Annotations): string[] =>
   (annotations ?? []).map((a) => a.value);

/**
 * Whether one column's lines together are within the parser's bound for one
 * annotation. They are parsed in one piece, between two turns of the event
 * loop, so many long lines on one column are refused as one long line is.
 */
const withinBound = (texts: string[]): boolean =>
   texts.reduce((chars, text) => chars + text.length, 0) <=
   MAX_ANNOTATION_CHARS;

/**
 * The `#(malloy)` tag Malloy writes on a result field (`calculation`). A line
 * carrying `@env.` is dropped before the parse, as the MOTLY path drops it:
 * the parser would fill it from the server's own environment. Only the lines
 * that name `calculation` are read, so a column's other lines cannot take it
 * past the bound: a lost `measure` would read as "not an aggregate".
 */
function malloyTag(annotations: Annotations): Tag | undefined {
   const own = lines(annotations).filter(
      (l) =>
         l.includes("calculation") &&
         routeOfNote(l) === "malloy" &&
         !hasEnvReference(l),
   );
   if (own.length === 0 || !withinBound(own)) return undefined;
   return parseBounded(own).tag;
}

/** The column's display tag (`# label=`, `# currency`). */
function displayTag(annotations: Annotations): Tag | undefined {
   const own = motlyAnnotations(lines(annotations));
   return withinBound(own) ? motlyTag(own) : undefined;
}

/** Longest `format` a column carries. A real one is under 50 characters. */
const MAX_FORMAT_CHARS = 1_000;

/**
 * Whether a format can serialize within {@link MAX_FORMAT_CHARS}: counts the
 * names and values it holds, and stops at the first past the limit.
 */
function formatFits(property: string, format: Tag): boolean {
   let room = MAX_FORMAT_CHARS;
   const visit = (name: string, tag: Tag): boolean => {
      const { eq } = tag;
      // At least one character each, so an empty node counts too.
      room -= name.length + (typeof eq === "string" ? eq.length : 0) + 1;
      if (room < 0) return false;
      if (Array.isArray(eq) && !eq.every((el) => visit("", el))) return false;
      for (const [key, child] of tag.entries()) {
         if (!visit(key, child)) return false;
      }
      return true;
   };
   return visit(property, format);
}

/**
 * The display format the renderer applies, re-serialized from the parsed tag
 * so it reads exactly as the renderer reads it. Only that one format property:
 * a `label=`, a chart tag, or a second format the renderer ignores is not
 * included. One too long to be a display format is left out.
 */
function formatOf(tag: Tag | undefined): string | undefined {
   if (!tag) return undefined;
   const p = FORMAT_PROPERTIES.find((name) => tag.has(name));
   if (!p) return undefined;
   const properties = { [p]: tag.dict[p] };
   try {
      if (!formatFits(p, tag.dict[p])) return undefined;
      const format = new Tag({
         properties,
      } as ConstructorParameters<typeof Tag>[0])
         .toString()
         .replace(/^#\s*/, "")
         .trim();
      return format.length <= MAX_FORMAT_CHARS ? format : undefined;
   } catch {
      return undefined;
   }
}

async function typeOf(
   t: Malloy.AtomicType,
   zone: ColumnTimezone | undefined,
   yielder: EventLoopYielder,
): Promise<Omit<ResultColumn, "name">> {
   switch (t.kind) {
      case "number_type":
         return t.subtype
            ? { type: "number", subtype: t.subtype }
            : { type: "number" };
      case "sql_native_type":
         return t.sql_type
            ? { type: "sql_native", sql_type: t.sql_type }
            : { type: "sql_native" };
      case "date_type":
         return t.timeframe
            ? { type: "date", timeframe: t.timeframe }
            : { type: "date" };
      case "timestamp_type":
      case "timestamptz_type": {
         // The zone is set here, not in columnOf, so an array's timestamp
         // elements carry it too.
         const type = t.kind.replace(/_type$/, "");
         const timezone = zone?.timezone;
         return {
            type,
            ...(t.timeframe ? { timeframe: t.timeframe } : {}),
            ...(timezone ? { timezone } : {}),
         };
      }
      case "record_type": {
         const fields: ResultColumn[] = [];
         for (const f of t.fields) {
            fields.push(
               await columnOf(
                  f.name,
                  f.type,
                  f.annotations,
                  zone?.fields?.get(f.name),
                  yielder,
               ),
            );
         }
         return { type: "record", fields };
      }
      case "array_type": {
         const element = await typeOf(t.element_type, zone, yielder);
         return element.type === "record"
            ? { type: "array", fields: element.fields }
            : { type: "array", element };
      }
      default:
         return { type: t.kind.replace(/_type$/, "") };
   }
}

async function columnOf(
   name: string,
   t: Malloy.AtomicType,
   annotations: Annotations,
   zone: ColumnTimezone | undefined,
   yielder: EventLoopYielder,
   measure = false,
): Promise<ResultColumn> {
   await yielder.maybeYield();
   const internal = malloyTag(annotations);
   const tag = displayTag(annotations);
   const label = tagText(tag, "label");
   const format = formatOf(tag);
   const { fields, element, timezone, ...type } = await typeOf(
      t,
      zone,
      yielder,
   );
   // Keys in the order the interface documents them, nested fields last.
   return {
      name,
      ...type,
      ...(label ? { label } : {}),
      ...(measure || internal?.has("calculation") ? { measure: true } : {}),
      ...(format ? { format } : {}),
      ...(timezone ? { timezone } : {}),
      ...(element ? { element } : {}),
      ...(fields ? { fields } : {}),
   };
}

/**
 * The columns of a result, in output order: each one's type, grain, label,
 * declared format, read from the schema, and the zone a timestamp reads in,
 * from `timezones`: the schema loses the zone of a nest inside a nest. A
 * column that fails to read is listed with its name and type only, rather
 * than failing the answer.
 *
 * Every column is read however many there are, and parsing their annotations
 * is the cost, so the loop hands the event loop a turn between columns: a
 * very wide result stalls no other request.
 */
export async function resultColumns(
   result: Malloy.Result,
   timezones?: ColumnTimezones,
): Promise<ResultColumn[]> {
   const yielder = createEventLoopYielder();
   const columns: ResultColumn[] = [];
   for (const field of result.schema?.fields ?? []) {
      if (
         field.kind !== "dimension" &&
         field.kind !== "measure" &&
         field.kind !== "calculate"
      ) {
         continue;
      }
      try {
         columns.push(
            await columnOf(
               field.name,
               field.type,
               field.annotations,
               timezones?.get(field.name),
               yielder,
               field.kind !== "dimension",
            ),
         );
      } catch {
         const kind = (field.type as { kind?: unknown } | undefined)?.kind;
         columns.push({
            name: field.name,
            type:
               typeof kind === "string"
                  ? kind.replace(/_type$/, "")
                  : "unknown",
         });
      }
   }
   return columns;
}
