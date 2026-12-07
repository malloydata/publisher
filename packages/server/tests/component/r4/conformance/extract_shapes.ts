// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The extract variant's own shapes (extract_conformance.component.spec.ts):
 * what only an extract has, each on the origins it names. A shape writes its
 * extract package and the live package its answers are compared with, per
 * origin: the extract's declarations (`#(extract)`, `compare=`, a watermark)
 * are on in the one and off in the other, and where a declared `compare=`
 * changes how a column compares, the live package reads the origin under the
 * comparison declared, so the two are compared under it.
 */

import type { GivenValue } from "@malloydata/malloy";
import type { Materialization } from "../../../../src/storage/DatabaseInterface";
import { DATA_FILES, POSTGRES_RAW_MODEL, RAW_MODEL } from "./data";
import {
   EXTRACT_ANNOTATIONS_DROPPED,
   EXTRACT_ARRAY_COLUMN_UNMAPPED,
   EXTRACT_REFINEMENT_COMPILE_ERROR,
   EXTRACT_STATEMENT_COMPARE_UNREAD,
   EXTRACT_TIMESTAMP_NS_UNMAPPED,
   EXTRACT_VIEW_OUTPUT_ORDER,
   type ExtractOrigin,
   type KnownBug,
} from "./extract_expectations";
import type { Tolerance } from "./field_difference";

export interface ExtractQuery {
   name: string;
   /** Default `m.malloy`. */
   model?: string;
   malloy: string;
   givens?: Record<string, GivenValue>;
   /**
    * Default `extract`: answered by an extract, equal to live. `live`: equal
    * to live and answered live (it reads no extract). `refused`: the extract
    * refuses what live answers. `denied`: both refuse (a gate).
    */
   expect?: "extract" | "live" | "refused" | "denied";
   /** With `refused` or `denied`: text the served refusal's message holds. */
   refusal?: string;
   /** A known bug its answer shows. */
   bug?: KnownBug;
   /** Metadata differences it may have from live's, each named; none by default. */
   tolerate?: Tolerance[];
   /** The origins it runs on (default the shape's). */
   origins?: ExtractOrigin[];
}

export interface ExtractShape {
   name: string;
   about: string;
   origins: ExtractOrigin[];
   /** The two packages, by file: the extract's, and its live origin's. */
   packages(origin: ExtractOrigin): {
      extract: Record<string, string>;
      live: Record<string, string>;
   };
   /** Statements run on the Postgres origin before the packages load. */
   seed?: string[];
   queries: ExtractQuery[];
   /** The extract package must fail to load, its error holding this text. */
   loadRefusal?: string | Partial<Record<ExtractOrigin, string>>;
   /** A known bug keeps it from loading. */
   bug?: KnownBug;
   /** Each build must fail every extract with this text, and nothing else. */
   buildFailure?: string;
   /**
    * Rounds after the first build: an origin change (Postgres statements, or
    * files rewritten in both packages), then a run, then every query again.
    */
   rounds?: {
      postgres?: string[];
      files?: Record<string, string>;
   }[];
   /** A problem with the settled run of `round` (0 the first), or none. */
   check?: (run: Materialization, round: number) => string | undefined;
}

const HEADER = "##! experimental { persistence }";

/**
 * Two packages from one text: `on` keeps the extract's declarations (each
 * written through `x`), off drops them; `files` are added to both.
 */
function pair(
   text: (x: (declaration: string) => string) => string,
   files: Record<string, string> = {},
): ReturnType<ExtractShape["packages"]> {
   const render = (on: boolean) => ({
      ...files,
      "m.malloy": text((d) => (on ? d : "")),
   });
   return { extract: render(true), live: render(false) };
}

/** The corpus's raw sources and data, on `origin`. */
function corpus(origin: ExtractOrigin): Record<string, string> {
   return {
      ...DATA_FILES,
      "raw.malloy": origin === "postgres" ? POSTGRES_RAW_MODEL : RAW_MODEL,
   };
}

/** A source over `sql` on `origin`'s connection. */
function sqlSource(origin: ExtractOrigin, name: string, sql: string): string {
   const connection = origin === "postgres" ? "pg" : "duckdb";
   return `source: ${name} is ${connection}.sql("""${sql}""")`;
}

/** Every extract entry in a settled run's manifest. */
function extractEntries(run: Materialization): {
   physicalTableName: string;
   dataAsOf?: string;
   extract: {
      target: string;
      generation: number;
      base?: unknown;
      upstreams?: { kind: string; target?: string; sourceEntityId?: string }[];
   };
   sourceEntityId?: string;
}[] {
   return Object.values(
      (run.manifest as { entries?: Record<string, unknown> } | null)?.entries ??
         {},
   ).filter((e) => (e as { extract?: unknown }).extract) as never;
}

const TYPED_DUCKDB = `SELECT * FROM (VALUES
  (1::BIGINT, 9223372036854775807::BIGINT, 4611686018427387904::HUGEINT,
   12345678901234.5678::DECIMAL(18,4), TIMESTAMP '2024-01-01 12:34:56.123456',
   TIMESTAMPTZ '2024-01-01 12:34:56.654321+02', DATE '2024-02-29', true, 'Ab'),
  (2::BIGINT, '-9223372036854775808'::BIGINT, '-5'::HUGEINT, -0.0001::DECIMAL(18,4),
   TIMESTAMP '1999-12-31 23:59:59.999999', TIMESTAMPTZ '1970-01-01 00:00:00+00',
   DATE '1900-01-01', false, ''),
  (3::BIGINT, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)
) t(id, big, huge, dec, ts, tstz, d, b, s)`;

const EVENTS_HEADER = "id,updated_at,amount";

/** The events an incremental extract copies, as a CSV, by row. */
function eventsCsv(rows: string[]): string {
   return [EVENTS_HEADER, ...rows].join("\n");
}

const EVENTS_1 = [
   "1,2024-01-01 00:00:00,10",
   "2,2024-01-02 00:00:00,20",
   "3,,30",
   "4,2024-01-04 00:00:00,40",
];
const EVENTS_2 = [
   "1,2024-01-01 00:00:00,10",
   "2,2024-01-02 00:00:00,20",
   "3,,31",
   "4,2024-01-04 00:00:00,41",
   "5,2024-01-05 00:00:00,50",
   "6,,60",
];
const EVENTS_3 = [
   "1,2024-01-01 00:00:00,10",
   "2,2024-01-02 00:00:00,20",
   "3,,31",
   "4,2024-01-04 00:00:00,41",
   "5,2024-01-06 00:00:00,55",
   "6,,60",
];
const NULLS_1 = ["1,,1", "2,,2"];
const NULLS_2 = ["1,,1", "2,,3", "3,,4"];

/** The rows as Postgres statements on `table`, replacing what it holds. */
function eventsSql(table: string, rows: string[]): string[] {
   const value = (cell: string) => (cell === "" ? "NULL" : `'${cell}'`);
   return [
      `DELETE FROM public.${table}`,
      `INSERT INTO public.${table} VALUES ${rows
         .map((r) => `(${r.split(",").map(value).join(", ")})`)
         .join(", ")}`,
   ];
}

function eventsRaw(origin: ExtractOrigin, name: string, file: string): string {
   return origin === "postgres"
      ? sqlSource(
           origin,
           name,
           `SELECT id, updated_at, amount FROM public.${file}`,
        )
      : sqlSource(
           origin,
           name,
           `SELECT CAST(id AS BIGINT) AS id, CAST(updated_at AS TIMESTAMP) AS updated_at,
         CAST(amount AS DOUBLE) AS amount
  FROM read_csv('data/${file}.csv', header=true, all_varchar=true)`,
        );
}

export const EXTRACT_SHAPES: ExtractShape[] = [
   {
      name: "types and mapping",
      about: "BIGINT at both ends of its range, a HUGEINT inside it (stored as a BIGINT), DECIMAL(18,4), timestamps to the microsecond, a timestamptz, dates, booleans, strings (one empty) and a row of NULLs, read back as live reads them",
      origins: ["duckdb", "postgres"],
      seed: [
         "CREATE TABLE public.typed (id bigint, big bigint, dec numeric(18,4), ts timestamp(6), tstz timestamptz, d date, b boolean, s text)",
         "INSERT INTO public.typed VALUES (1, 9223372036854775807, 12345678901234.5678, '2024-01-01 12:34:56.123456', '2024-01-01 12:34:56.654321+02', '2024-02-29', true, 'Ab'), (2, -9223372036854775808, -0.0001, '1999-12-31 23:59:59.999999', '1970-01-01 00:00:00+00', '1900-01-01', false, ''), (3, NULL, NULL, NULL, NULL, NULL, NULL, NULL)",
      ],
      packages: (origin) =>
         pair(
            (x) => `${
               origin === "postgres"
                  ? sqlSource(origin, "typed_raw", "SELECT * FROM public.typed")
                  : sqlSource(origin, "typed_raw", TYPED_DUCKDB)
            }

${x('#(extract) into="credible.typed"')}
source: typed is typed_raw -> {
  select: id, big, ${origin === "duckdb" ? "huge, " : ""}dec, ts, tstz, d, b, s
}
`,
         ),
      queries: [
         {
            // `big` is read as text: Malloy reads a Postgres bigint past 2^53
            // live as a rounded number, where the copy holds it exactly.
            name: "every value of every type",
            malloy:
               "run: typed -> { select: id, dec, dec_text is dec::string, ts, ts_text is ts::string, tstz, tstz_text is tstz::string, d, b, s, big_text is big::string; order_by: id }",
         },
         {
            name: "a HUGEINT inside BIGINT's range",
            origins: ["duckdb"],
            malloy:
               "run: typed -> { select: id, huge, huge_text is huge::string; order_by: id }",
         },
         {
            name: "aggregates over each type",
            malloy:
               "run: typed -> { aggregate: s is dec.sum(), last_ts is ts.max(), first_tz is tstz.min(), dated is count(d), yes is count() { where: b }, texts is count(s) }",
         },
         {
            name: "a filter to the microsecond",
            malloy:
               "run: typed -> { where: ts > @1999-12-31 23:59:59; select: id, ts_text is ts::string }",
         },
         {
            name: "a filter on an empty string and on NULL",
            malloy:
               "run: typed -> { where: s = '' or s = null; select: id; order_by: id }",
         },
      ],
   },
   {
      name: "values a copy cannot hold",
      about: "A HUGEINT past BIGINT's signed 64-bit range and an infinite date: each build fails extract-precision-lost, and readers are refused, never answered from a rounded copy or live",
      origins: ["duckdb"],
      packages: (origin) =>
         pair(
            (
               x,
            ) => `${sqlSource(origin, "wide_raw", "SELECT 1 AS id, 18446744073709551616::HUGEINT AS v")}
${sqlSource(origin, "endless_raw", "SELECT 1 AS id, 'infinity'::DATE AS v")}

${x('#(extract) into="credible.wide"')}
source: wide is wide_raw -> { select: id, v }

${x('#(extract) into="credible.endless"')}
source: endless is endless_raw -> { select: id, v }
`,
         ),
      buildFailure: "extract-precision-lost",
      queries: [
         {
            name: "a HUGEINT past BIGINT",
            malloy: "run: wide -> { select: id }",
            expect: "refused",
            refusal: "EXTRACT_AWAITING_BUILD",
         },
         {
            name: "an infinite date",
            malloy: "run: endless -> { select: id }",
            expect: "refused",
            refusal: "EXTRACT_AWAITING_BUILD",
         },
      ],
   },
   {
      name: "a timestamp past the microsecond",
      about: "A DuckDB TIMESTAMP_NS with a digit past the microsecond: docs/extracts.md maps it to TIMESTAMP and fails its build extract-precision-lost",
      origins: ["duckdb"],
      bug: {
         bug: EXTRACT_TIMESTAMP_NS_UNMAPPED,
         today: String.raw`[extract-type-unmapped] fine.v is sql native on duckdb`,
      },
      packages: (origin) =>
         pair(
            (
               x,
            ) => `${sqlSource(origin, "fine_raw", "SELECT 1 AS id, TIMESTAMP_NS '2024-01-01 00:00:00.123456789' AS v")}

${x('#(extract) into="credible.fine"')}
source: fine is fine_raw -> { select: id, v }
`,
         ),
      buildFailure: "extract-precision-lost",
      queries: [
         {
            name: "a nanosecond timestamp",
            malloy: "run: fine -> { select: id }",
            expect: "refused",
            refusal: "EXTRACT_AWAITING_BUILD",
         },
      ],
   },
   {
      name: "origin array and record columns",
      about: "An origin column that is an array (a DuckDB list, a Postgres array) and one that is a record (a DuckDB struct), which docs/extracts.md copies: read back whole, through .each, and by a record's member",
      origins: ["duckdb", "postgres"],
      seed: [
         "CREATE TABLE public.arrs (id bigint, nums bigint[])",
         "INSERT INTO public.arrs VALUES (1, ARRAY[1, 2]), (2, ARRAY[]::bigint[]), (3, NULL)",
      ],
      packages: (origin) =>
         pair(
            (x) => `${
               origin === "postgres"
                  ? sqlSource(
                       origin,
                       "arrs_raw",
                       "SELECT id, nums FROM public.arrs",
                    )
                  : sqlSource(
                       origin,
                       "arrs_raw",
                       "SELECT * FROM (VALUES (1, [1, 2]::BIGINT[], {'a': 1, 'b': 'x'}), (2, []::BIGINT[], {'a': 2, 'b': 'y'}), (3, NULL, NULL)) t(id, nums, rec)",
                    )
            }

${x('#(extract) into="credible.arrs"')}
source: arrs is arrs_raw -> { select: id, nums${origin === "duckdb" ? ", rec" : ""} }
`,
         ),
      bug: {
         bug: EXTRACT_ARRAY_COLUMN_UNMAPPED,
         today: {
            duckdb: "[extract-type-unmapped] arrs.nums is array on duckdb",
            postgres: "[extract-type-unmapped] arrs.nums is array on pg",
         },
      },
      queries: [
         {
            name: "each array value",
            malloy:
               "run: arrs -> { group_by: v is nums.each; aggregate: c is count(); order_by: v }",
         },
         {
            name: "a record's member",
            // The copy types it bigint where live says integer.
            tolerate: ["number-subtype"],
            origins: ["duckdb"],
            malloy:
               "run: arrs -> { select: id, a is rec.a, b is rec.b; order_by: id }",
         },
      ],
   },
   {
      name: "an unconstrained numeric",
      about: "A Postgres numeric with no precision: no DECIMAL is sure to hold it, so the load fails extract-numeric-unconstrained",
      origins: ["postgres"],
      seed: [
         "CREATE TABLE public.loose (id bigint, amount numeric)",
         "INSERT INTO public.loose VALUES (1, 1.5)",
      ],
      packages: (origin) =>
         pair(
            (
               x,
            ) => `${sqlSource(origin, "loose_raw", "SELECT id, amount FROM public.loose")}

${x('#(extract) into="credible.loose"')}
source: loose is loose_raw -> { select: id, amount }
`,
         ),
      loadRefusal: "[extract-numeric-unconstrained]",
      queries: [
         { name: "the column", malloy: "run: loose -> { select: id, amount }" },
      ],
   },
   {
      name: "a case-insensitive collation, unacknowledged",
      about: "A column under a case-insensitive collation (Postgres: a nondeterministic ICU collation; DuckDB: NOCASE) with no compare=: the copy compares exactly, which the author has not acknowledged, so the load fails",
      origins: ["duckdb", "postgres"],
      seed: [
         "CREATE COLLATION IF NOT EXISTS ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
         "CREATE TABLE public.people_u (id bigint, name text COLLATE ci)",
         "INSERT INTO public.people_u VALUES (1, 'Bob'), (2, 'bob'), (3, 'BOB'), (4, 'al')",
      ],
      packages: (origin) =>
         pair(
            (x) => `${
               origin === "postgres"
                  ? sqlSource(
                       origin,
                       "people_raw",
                       "SELECT id, name FROM public.people_u",
                    )
                  : sqlSource(
                       origin,
                       "people_raw",
                       "SELECT id, name COLLATE NOCASE AS name FROM (VALUES (1::BIGINT, 'Bob'), (2::BIGINT, 'bob'), (3::BIGINT, 'BOB'), (4::BIGINT, 'al')) t(id, name)",
                    )
            }

${x('#(extract) into="credible.people"')}
source: people is people_raw -> { select: id, name }
`,
         ),
      loadRefusal: "[extract-collation-unacknowledged]",
      queries: [
         {
            name: "grouped by the column",
            malloy:
               "run: people -> { group_by: name; aggregate: n is count() }",
         },
      ],
   },
   {
      name: 'a case-insensitive collation, compare="exact"',
      about: 'The same column declared compare="exact": the extract loads, and its answers equal the origin read under an exact comparison (Postgres COLLATE "C"; DuckDB without NOCASE): grouping, equality and order',
      origins: ["duckdb", "postgres"],
      seed: [
         "CREATE COLLATION IF NOT EXISTS ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
         "CREATE TABLE public.people_x (id bigint, name text COLLATE ci)",
         "INSERT INTO public.people_x VALUES (1, 'Bob'), (2, 'bob'), (3, 'BOB'), (4, 'al')",
      ],
      packages: (origin) => {
         const raw = (exact: boolean) =>
            origin === "postgres"
               ? sqlSource(
                    origin,
                    "people_raw",
                    `SELECT id, name${exact ? ' COLLATE "C" AS name' : ""} FROM public.people_x`,
                 )
               : sqlSource(
                    origin,
                    "people_raw",
                    `SELECT id, name${exact ? "" : " COLLATE NOCASE"} AS name FROM (VALUES (1::BIGINT, 'Bob'), (2::BIGINT, 'bob'), (3::BIGINT, 'BOB'), (4::BIGINT, 'al')) t(id, name)`,
                 );
         const model = (on: boolean) => `${raw(!on)}

${on ? '#(extract) into="credible.people"\n' : ""}source: people is people_raw -> {
  select: id
    ${on ? '#(column) compare="exact"\n    ' : ""}name
}
`;
         return {
            extract: { "m.malloy": model(true) },
            live: { "m.malloy": model(false) },
         };
      },
      queries: [
         {
            name: "grouped by the column",
            malloy:
               "run: people -> { group_by: name; aggregate: n is count(); order_by: name }",
         },
         {
            name: "equal to one case",
            malloy:
               "run: people -> { where: name = 'bob'; select: id; order_by: id }",
         },
         {
            name: "ordered by the column",
            malloy: "run: people -> { select: name, id; order_by: name, id }",
         },
      ],
   },
   {
      name: 'a compare="exact" before a select: statement',
      about: 'The case-insensitive column declared compare="exact" in the form docs/extracts.md shows, before a select: statement: it must load and answer as the field form does',
      origins: ["postgres"],
      bug: {
         bug: EXTRACT_STATEMENT_COMPARE_UNREAD,
         today: String.raw`[extract-collation-unacknowledged] people.name compares under ci`,
      },
      seed: [
         "CREATE COLLATION IF NOT EXISTS ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)",
         "CREATE TABLE public.people_s (id bigint, name text COLLATE ci)",
         "INSERT INTO public.people_s VALUES (1, 'Bob'), (2, 'bob'), (3, 'BOB'), (4, 'al')",
      ],
      packages: (origin) => {
         const model = (on: boolean) => `${sqlSource(
            origin,
            "people_raw",
            `SELECT id, name${on ? "" : ' COLLATE "C" AS name'} FROM public.people_s`,
         )}

${on ? '#(extract) into="credible.people"\n' : ""}source: people is people_raw -> {
  select: id
  ${on ? '#(column) compare="exact"\n  ' : ""}select: name
}
`;
         return {
            extract: { "m.malloy": model(true) },
            live: { "m.malloy": model(false) },
         };
      },
      queries: [
         {
            name: "grouped by the column",
            malloy:
               "run: people -> { group_by: name; aggregate: n is count(); order_by: name }",
         },
      ],
   },
   {
      name: "a padded char(n)",
      about: "A Postgres char(4), which ignores trailing spaces: read raw it is refused (extract-collation-unacknowledged, its padding example); cast to text and declared compare=\"exact\", the fix offered, the copy's grouping equals live's",
      origins: ["postgres"],
      seed: [
         "CREATE TABLE public.coded (id bigint, code char(4))",
         "INSERT INTO public.coded VALUES (1, 'ab'), (2, 'ab  '), (3, 'cd'), (4, NULL)",
      ],
      packages: (origin) =>
         pair(
            (
               x,
            ) => `${sqlSource(origin, "coded_raw", "SELECT id, code FROM public.coded")}

${x('#(extract) into="credible.coded"')}
source: coded is coded_raw -> {
  select: id
    ${x('#(column) compare="exact"')}
    code_t is code::"text"
}
`,
         ),
      queries: [
         {
            name: "grouped by the cast column",
            malloy:
               "run: coded -> { group_by: code_t; aggregate: n is count(); order_by: code_t }",
         },
         {
            name: "equal to the trimmed value",
            malloy:
               "run: coded -> { where: code_t = 'ab'; select: id; order_by: id }",
         },
      ],
   },
   {
      name: "a padded char(n), unacknowledged",
      about: "The char(4) column copied as it is, with no cast and no compare=: refused",
      origins: ["postgres"],
      seed: [
         "CREATE TABLE public.coded_raw (id bigint, code char(4))",
         "INSERT INTO public.coded_raw VALUES (1, 'ab'), (2, 'ab  ')",
      ],
      packages: (origin) =>
         pair(
            (
               x,
            ) => `${sqlSource(origin, "raw_codes", "SELECT id, code FROM public.coded_raw")}

${x('#(extract) into="credible.codes"')}
source: codes is raw_codes -> { select: id, code }
`,
         ),
      loadRefusal: "[extract-collation-unacknowledged]",
      queries: [
         { name: "the column", malloy: "run: codes -> { select: id, code }" },
      ],
   },
   {
      name: "views, named queries and refinements",
      about: "A view target and a named-query target: each called as written, after a later stage, refined on a plain projection and by limit:, a reader over the query, a nest of the view (refused), a refinement the copy cannot compile (refused), and another query on the view's source (live)",
      origins: ["duckdb", "postgres"],
      packages: (origin) =>
         pair(
            (x) => `import "raw.malloy"

source: ov is orders_raw extend {
  measure: total is amount.sum()
  ${x('#(extract) into="credible.ov_by_region"')}
  view: by_region is { group_by: region; aggregate: total, n is count() }
  ${x('#(extract) into="credible.ov_pairs"')}
  view: pairs is { group_by: status, region }
}

${x('#(extract) into="credible.by_status"')}
query: by_status is orders_raw -> {
  group_by: status
  aggregate: total is amount.sum()
  order_by: status
}

source: status_reader is by_status extend { measure: grand is total.sum() }
`,
            corpus(origin),
         ),
      queries: [
         {
            name: "the view called",
            malloy: "run: ov -> by_region",
            bug: {
               bug: `${EXTRACT_VIEW_OUTPUT_ORDER}; ${EXTRACT_ANNOTATIONS_DROPPED}`,
               today: String.raw`fields: region.name: "region" against "n"`,
            },
         },
         {
            // No aggregate output, so no annotation bug 2 drops: its order alone.
            name: "a view of dimensions only",
            malloy: "run: ov -> pairs",
            bug: {
               bug: EXTRACT_VIEW_OUTPUT_ORDER,
               today: String.raw`fields: status.name: "status" against "region"`,
            },
         },
         {
            name: "a later stage after the view",
            tolerate: ["number-subtype"],
            malloy:
               "run: ov -> by_region -> { select: region, n; order_by: region }",
         },
         {
            name: "the view refined on a projection",
            malloy: "run: ov -> by_region + { where: region = 'north' }",
            bug: {
               bug: `${EXTRACT_VIEW_OUTPUT_ORDER}; ${EXTRACT_ANNOTATIONS_DROPPED}`,
               today: String.raw`fields: region.name: "region" against "n"`,
            },
         },
         {
            name: "a nest of the view",
            malloy: "run: ov -> { group_by: status; nest: by_region }",
            expect: "refused",
            refusal: "EXTRACT_REFINEMENT_REFUSED",
         },
         {
            name: "another query on the view's source",
            malloy: "run: ov -> { group_by: status; aggregate: total }",
            expect: "live",
         },
         {
            name: "the named query",
            malloy: "run: by_status",
            bug: {
               bug: EXTRACT_ANNOTATIONS_DROPPED,
               today: String.raw`fields: total.annotations: ["#(malloy)  calculation"] against ["#(malloy)  drill_expression { kind = field_reference name = total code = total }"]`,
            },
         },
         {
            name: "the named query refined by limit:",
            malloy: "run: by_status + { limit: 2 }",
            bug: {
               bug: EXTRACT_ANNOTATIONS_DROPPED,
               today: String.raw`fields: total.annotations: ["#(malloy)  calculation"] against ["#(malloy)  drill_expression { kind = field_reference name = total code = total }"]`,
            },
         },
         {
            name: "a later stage after the named query",
            malloy: "run: by_status -> { aggregate: t is total.sum() }",
         },
         {
            name: "a reader built on the named query",
            malloy: "run: status_reader -> { aggregate: grand }",
         },
         {
            name: "a refinement the copy cannot compile",
            malloy: "run: by_status + { where: amount > 1 }",
            expect: "refused",
            refusal: "EXTRACT_REFINEMENT_REFUSED",
            bug: {
               bug: EXTRACT_REFINEMENT_COMPILE_ERROR,
               today: String.raw`refused, but not with EXTRACT_REFINEMENT_REFUSED: line 1:27 'amount' is not defined`,
            },
         },
      ],
   },
   {
      name: "gates and givens on the target",
      about: "#(authorize) and #(access_filter) on an extract's source, and a given-reading where: in its extension, outside the copied part: enforced per caller over the copy, as strictly as live",
      origins: ["duckdb", "postgres"],
      packages: (origin) =>
         pair(
            (x) => `##! experimental { persistence givens }
import "raw.malloy"

given: ROLE :: string
given: REGIONS :: string[]
given: STATUS :: string is 'placed'

${x('#(extract) into="credible.gated"')}
#(authorize) 'analyst' = $ROLE
#(access_filter) region in $REGIONS
source: gated is orders_raw -> { select: id, region, status, amount } extend {
  where: status = $STATUS
  measure: total is amount.sum()
}
`,
            corpus(origin),
         ),
      queries: [
         {
            name: "an analyst, two regions",
            malloy: "run: gated -> { group_by: region; aggregate: total }",
            givens: { ROLE: "analyst", REGIONS: ["north", "east"] },
         },
         {
            name: "an analyst, another region and status",
            malloy: "run: gated -> { group_by: region; aggregate: total }",
            givens: { ROLE: "analyst", REGIONS: ["west"], STATUS: "shipped" },
         },
         {
            name: "a caller the gate denies",
            malloy: "run: gated -> { aggregate: total }",
            givens: { ROLE: "viewer", REGIONS: ["north"] },
            expect: "denied",
         },
      ],
   },
   {
      name: "a given in the copied part",
      about: "A given read inside the copied -> { … } part: the copy would be built for no caller, so the load fails extract-caller-dependent",
      origins: ["duckdb", "postgres"],
      packages: (origin) =>
         pair(
            (x) => `##! experimental { persistence givens }
import "raw.malloy"

given: REGION :: string is 'north'

${x('#(extract) into="credible.mine"')}
source: mine is orders_raw -> {
  where: region = $REGION
  select: id, region, amount
}
`,
            corpus(origin),
         ),
      loadRefusal: "[extract-caller-dependent]",
      queries: [
         {
            name: "the rows",
            malloy: "run: mine -> { aggregate: n is count() }",
         },
      ],
   },
   {
      name: "incremental generations",
      about: "A range-replace incremental extract (NULL watermarks in every delta), a merge-key one with lookback=, and one whose every watermark is NULL: a full generation, then two deltas (rows added, a NULL-watermark row and a row at the mark changed, a row's watermark moved forward), each equal to live, each extending the first generation's table",
      origins: ["duckdb", "postgres"],
      seed: [
         "CREATE TABLE public.events (id bigint, updated_at timestamp, amount double precision)",
         "CREATE TABLE public.nulls (id bigint, updated_at timestamp, amount double precision)",
         ...eventsSql("events", EVENTS_1),
         ...eventsSql("nulls", NULLS_1),
      ],
      packages: (origin) =>
         pair(
            (x) => `${eventsRaw(origin, "events_raw", "events")}
${eventsRaw(origin, "nulls_raw", "nulls")}

${x('#(extract) into="credible.ranged" refresh="incremental" watermark="updated_at"')}
source: ranged is events_raw -> { select: id, updated_at, amount }

${x('#(extract) into="credible.merged" refresh="incremental" watermark="updated_at" merge_key="id" lookback="1d"')}
source: merged is events_raw -> { select: id, updated_at, amount }

${x('#(extract) into="credible.all_null" refresh="incremental" watermark="updated_at"')}
source: all_null is nulls_raw -> { select: id, updated_at, amount }
`,
            origin === "duckdb"
               ? {
                    "data/events.csv": eventsCsv(EVENTS_1),
                    "data/nulls.csv": eventsCsv(NULLS_1),
                 }
               : {},
         ),
      rounds: [
         {
            postgres: [
               ...eventsSql("events", EVENTS_2),
               ...eventsSql("nulls", NULLS_2),
            ],
            files: {
               "data/events.csv": eventsCsv(EVENTS_2),
               "data/nulls.csv": eventsCsv(NULLS_2),
            },
         },
         {
            postgres: eventsSql("events", EVENTS_3),
            files: { "data/events.csv": eventsCsv(EVENTS_3) },
         },
      ],
      check: (run, round) => {
         const entries = extractEntries(run);
         if (entries.length !== 3) return `${entries.length} extract entries`;
         for (const e of entries) {
            if (e.extract.generation !== round + 1) {
               return `${e.extract.target} built generation ${e.extract.generation} in round ${round + 1}`;
            }
            if (!e.physicalTableName.endsWith("__g1")) {
               return `${e.extract.target} wrote ${e.physicalTableName}, not its first generation's table`;
            }
            if (round > 0 && !e.extract.base) {
               return `${e.extract.target}'s round ${round + 1} is not incremental`;
            }
         }
         return undefined;
      },
      queries: [
         {
            name: "the range-replaced rows",
            malloy: "run: ranged -> { select: *; order_by: id }",
         },
         {
            name: "the merged rows",
            malloy: "run: merged -> { select: *; order_by: id }",
         },
         {
            name: "the all-NULL watermark rows",
            malloy: "run: all_null -> { select: *; order_by: id }",
         },
         {
            name: "a total over the range-replaced rows",
            malloy:
               "run: ranged -> { aggregate: t is amount.sum(), n is count() }",
         },
      ],
   },
   {
      name: "chains",
      about: "An extract over an extract (built from the upstream's copy, extract.upstreams naming it), and an extract over a #(materialize) source (built from the stored rows, extract.upstreams naming the table, its dataAsOf the table's)",
      origins: ["duckdb", "postgres"],
      packages: (origin) =>
         pair(
            (x) => `${HEADER}
import "raw.malloy"

${x('#(extract) into="credible.up"')}
source: up is orders_raw -> { select: id, region, status, amount }

${x('#(extract) into="credible.down"')}
query: down is up -> {
  group_by: region
  aggregate: total is amount.sum(), n is count()
}

${x("#(materialize)")}
source: stored is orders_raw -> {
  group_by: status, region
  aggregate: total is amount.sum()
}

${x('#(extract) into="credible.over_stored"')}
query: over_stored is stored -> {
  group_by: status
  aggregate: t is total.sum()
}
`,
            corpus(origin),
         ),
      check: (run) => {
         const entries = extractEntries(run);
         const of = (target: string) =>
            entries.find((e) => e.extract.target === target);
         const down = of("credible.down");
         if (
            !down?.extract.upstreams?.some(
               (u) => u.kind === "extract" && u.target === "credible.up",
            )
         ) {
            return `credible.down's upstreams: ${JSON.stringify(down?.extract.upstreams)}`;
         }
         const overStored = of("credible.over_stored");
         const stored = overStored?.extract.upstreams?.find(
            (u) => u.kind === "stored",
         );
         if (!stored) {
            return `credible.over_stored's upstreams: ${JSON.stringify(overStored?.extract.upstreams)}`;
         }
         const table = Object.values(
            (run.manifest as { entries?: Record<string, unknown> } | null)
               ?.entries ?? {},
         ).find(
            (e) =>
               (e as { sourceEntityId?: string }).sourceEntityId ===
               stored.sourceEntityId,
         ) as { dataAsOf?: string } | undefined;
         if (!table?.dataAsOf || overStored?.dataAsOf !== table.dataAsOf) {
            return `credible.over_stored's dataAsOf ${overStored?.dataAsOf}, its table's ${table?.dataAsOf}`;
         }
         return undefined;
      },
      queries: [
         {
            name: "the downstream extract",
            malloy: "run: down",
            bug: {
               bug: EXTRACT_ANNOTATIONS_DROPPED,
               today: String.raw`fields: total.annotations: ["#(malloy)  calculation"] against ["#(malloy)  drill_expression { kind = field_reference name = total code = total }"]`,
            },
         },
         {
            name: "the extract over the stored table",
            malloy: "run: over_stored",
            bug: {
               bug: EXTRACT_ANNOTATIONS_DROPPED,
               today: String.raw`fields: t.annotations: ["#(malloy)  calculation"] against ["#(malloy)  drill_expression { kind = field_reference name = t code = t }"]`,
            },
         },
         {
            name: "the upstream extract",
            malloy: "run: up -> { group_by: status; aggregate: n is count() }",
         },
      ],
   },
];
