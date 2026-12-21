// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The `#(test)` route's reader. Each note is read on its own (one line, or
 * one `#|(test) … |#` block, is one declaration: open question 2), never as
 * the tag Malloy merges every note on an object into, so two thresholds on
 * one field stay two tests.
 *
 * {@link readTestNote} turns one note into the tests it declares and the
 * findings it carries. A finding is `malformed`: on a model file it fails the
 * load (D2); on a test file, which the load skips, it fails the test run
 * (open question 4). Nothing here runs a test.
 */

import path from "path";
import type { DocumentLocation } from "@malloydata/malloy";
import type { Tag } from "@malloydata/malloy-tag";
import {
   nearestKey,
   payloadsOnRoute,
   PUBLISHER_ROUTES,
   unreadRouteKeys,
   type AnnotationFinding,
   type KeySpec,
} from "../core/annotations/annotation_reader";
import { listed } from "../core/annotations/annotation_placement";
import { parseBounded } from "../core/annotations/motly";
import {
   CASE_KEYS,
   TEST_INVALID_CODE,
   TEST_PLACEMENTS,
   TEST_UNKNOWN_KEY_CODE,
   TEST_UNPARSEABLE_CODE,
   type TestPlacement,
} from "../core/annotations/test_keys";

/**
 * The route's typed keys, from the registry: the keys every placement takes
 * (`keyTypes`), and each placement's own (`keyTypesByPlacement`).
 */
const TEST_ROUTE = PUBLISHER_ROUTES.test;
const ROUTE_KEYS: ReadonlySet<string> = TEST_ROUTE.keys ?? new Set();
const ROUTE_GROUPS = TEST_ROUTE.groups ?? {};

/** The typed paths a placement reads: the shared keys and its own. */
function typesAt(placement: TestPlacement): Readonly<Record<string, KeySpec>> {
   return {
      ...TEST_ROUTE.keyTypes,
      ...TEST_ROUTE.keyTypesByPlacement?.[placement],
   };
}

/** The top-level keys a placement reads. */
function keysAt(placement: TestPlacement): ReadonlySet<string> {
   return new Set(Object.keys(typesAt(placement)).map((p) => p.split(".")[0]));
}

/** The words a key typed as a list of words takes, from the registry. */
function wordsOf<T extends string>(
   placement: TestPlacement,
   path: string,
): readonly T[] {
   const value = typesAt(placement)[path]?.value;
   return (Array.isArray(value) ? value : []) as readonly T[];
}

/** Where a key belongs, for a `test-invalid` message: `a dimension or a source`. */
function whereKeyBelongs(key: string): string {
   return listed(TEST_PLACEMENTS.filter((p) => keysAt(p).has(key)));
}

/** A scalar a test compares or binds: what a MOTLY value reads back as. */
export type TestScalar = string | number | boolean | Date | null;
export type TestRow = Record<string, TestScalar>;

/** Rows standing in for one fixture table, for one test (`fixture_rows=`). */
export interface InlineFixture {
   /** As its fixture file is named: `<connection>.<table>`. */
   table: string;
   rows: TestRow[];
}

/** What a named query's test expects. Exactly one form. */
export type Expectation =
   | { kind: "rows"; rows: TestRow[] }
   | { kind: "file"; file: string }
   | { kind: "empty" }
   | { kind: "refused"; outcome?: string; error?: string };

/** One check a field or source test makes. */
export type FieldCheck =
   | { kind: "unique"; fields?: string[] }
   | { kind: "not_null"; fields?: string[] }
   | { kind: "accepted_values"; values: TestScalar[] }
   | { kind: "relationships"; fields?: string[]; to: string[] }
   | { kind: "range"; min?: number; max?: number }
   | { kind: "rows"; min?: number; max?: number }
   | { kind: "recency"; field: string; maxAgeMs: number; maxAge: string }
   | { kind: "use"; target: string }
   /**
    * Generated, never written (T5): a `join_one` that repeats no row of its
    * source. `field` is a field of the joined source to select through it.
    */
   | { kind: "join_fanout"; join: string; field: string; target: string };

/** Options a case may set over its test's defaults. */
export interface TestSetup {
   givens: Record<string, TestScalar>;
   fixtures?: string;
   fixtureRows: InlineFixture[];
   now?: string;
   timezone?: string;
   skip?: string;
   xfail?: string;
   tolerance: { abs?: number; rel?: number };
}

/** One test, as declared: what the runner runs and reports. */
export interface TestDeclaration {
   /** Stable (D4): derived `<subject>.<kind>`, or `name=`; a case adds `[<id>]`. */
   name: string;
   /** The source, `source.field`, or named query the note is on. */
   subject: string;
   placement: TestPlacement;
   /** What it checks: a query's expectation, or a field or source check. */
   check:
      | { kind: "query"; expect: Expectation }
      | { kind: "field"; check: FieldCheck };
   /**
    * Where it runs (`on=`): fixtures by default on a named query, both
    * elsewhere. A field or source check states a fact about every dataset,
    * fixtures included, so CI runs it without `on="both"` on each line.
    */
   on: "fixtures" | "data" | "both";
   /**
    * Whether `on=` was written. A fixture run skips a defaulted check it
    * cannot judge there (no fixture set, or a clock it cannot read).
    */
   onWritten: boolean;
   severity: "error" | "warn";
   maxFailures: number;
   /** Rows of failing data a run may show its caller; never in a record. */
   limit: number;
   where?: string;
   tags: string[];
   description?: string;
   /** D5: `readers` by default for an error, `maintainers` for a warning. */
   audience: "readers" | "maintainers";
   /**
    * Whether `audience=` was written. A default follows the severity in
    * force, so a `publisher.json` override to `warn` makes it `maintainers`.
    */
   audienceWritten: boolean;
   /** D6, resolved: whether it was written, and what it is. */
   runAs: "system" | "caller";
   runAsWritten: boolean;
   setup: TestSetup;
   /** For a case of `cases=[…]`: its id. */
   caseId?: string;
   at?: DocumentLocation;
}

/** One note read: the tests it declares, and what is wrong with it. */
export interface TestNoteReading {
   tests: TestDeclaration[];
   findings: AnnotationFinding[];
}

/**
 * Whether a golden path, as written, leaves the package: absolute (a drive
 * or a leading slash) or climbing above the root. A link inside the package
 * that leads out is the run's to find, on disk.
 */
function leavesPackage(file: string): boolean {
   const posix = file.replace(/\\/g, "/");
   if (posix.startsWith("/") || /^[A-Za-z]:/.test(posix)) return true;
   const normal = path.posix.normalize(posix);
   return normal === ".." || normal.startsWith("../");
}

/** A Tag's value as plain data: a list, an object of its properties, a scalar or a flag. */
export function tagValue(tag: Tag | undefined): unknown {
   if (tag === undefined) return undefined;
   const array = tag.array();
   if (array !== undefined) return array.map((t) => tagValue(t));
   if (tag.hasProperties() && tag.scalarType() === undefined) {
      const out: Record<string, unknown> = {};
      for (const [key, value] of tag.entries()) {
         if (!tag.has(key)) continue; // a `-key` deletion declares nothing
         out[key] = tagValue(value);
      }
      return out;
   }
   switch (tag.scalarType()) {
      case "string":
         return tag.text() ?? "";
      case "number":
         return tag.numeric() ?? null;
      case "boolean":
         return tag.boolean() ?? null;
      case "date":
         return tag.date() ?? null;
      default:
         // A bare key (`unique`, `expect.empty`) is a flag.
         return true;
   }
}

function isScalar(v: unknown): v is TestScalar {
   return (
      v === null ||
      typeof v === "string" ||
      typeof v === "number" ||
      typeof v === "boolean" ||
      v instanceof Date
   );
}

function isPlainObject(v: unknown): v is Record<string, unknown> {
   return (
      typeof v === "object" &&
      v !== null &&
      !Array.isArray(v) &&
      !(v instanceof Date)
   );
}

/** Flatten `{ a: { b: 1 } }` to `{ "a.b": 1 }`: a column named with a dot. */
function flatRow(
   value: Record<string, unknown>,
   prefix = "",
): Record<string, unknown> {
   const out: Record<string, unknown> = {};
   for (const [k, v] of Object.entries(value)) {
      const key = prefix ? `${prefix}.${k}` : k;
      if (isPlainObject(v)) Object.assign(out, flatRow(v, key));
      else out[key] = v;
   }
   return out;
}

/** A duration such as `24h`, `30m`, `7d`, `1w` or `90s`, in milliseconds. */
export function parseDuration(text: string): number | undefined {
   // A whole number and one unit (annotation-rules.md): `1.5h` is no duration.
   const match = /^\s*(\d+)\s*(s|m|h|d|w)\s*$/i.exec(text);
   if (!match) return undefined;
   const n = Number(match[1]);
   const unit: Record<string, number> = {
      s: 1_000,
      m: 60_000,
      h: 3_600_000,
      d: 86_400_000,
      w: 604_800_000,
   };
   const ms = n * unit[match[2].toLowerCase()];
   // A number too long for a double is no duration: `Infinity` would pass
   // every age.
   return Number.isFinite(ms) ? ms : undefined;
}

/** Whether `zone` is an IANA time zone this runtime knows. */
export function validZone(zone: string): boolean {
   try {
      new Intl.DateTimeFormat("en-US", { timeZone: zone });
      return true;
   } catch {
      return false;
   }
}

/**
 * An ISO date or timestamp as an instant, in milliseconds. A timestamp must
 * name its zone (`Z` or an offset): an offset-free one would be read in the
 * runner's own zone, so the same test could pin a different clock in CI. A
 * bare date is midnight UTC.
 */
export function parseInstant(text: string): number | undefined {
   const iso =
      /^\d{4}-\d{2}-\d{2}([T ]\d{2}:\d{2}(:\d{2}(\.\d+)?)?(Z|[+-]\d{2}:?\d{2}))?$/i;
   if (!iso.test(text.trim())) return undefined;
   // Date.parse rolls a day that does not exist (`2026-02-30`) into the
   // next month, so the calendar date is checked on its own.
   const [y, m, d] = text.trim().slice(0, 10).split("-").map(Number);
   // setUTCFullYear, since Date.UTC reads a year below 100 as 19xx.
   const day = new Date(0);
   day.setUTCFullYear(y, m - 1, d);
   if (
      day.getUTCFullYear() !== y ||
      day.getUTCMonth() !== m - 1 ||
      day.getUTCDate() !== d
   ) {
      return undefined;
   }
   const ms = Date.parse(text.trim().replace(" ", "T"));
   return Number.isNaN(ms) ? undefined : ms;
}

/** The first line of a note, for a message. */
function firstLine(text: string): string {
   const line = text.trim().split(/[\r\n]/, 1)[0] ?? "";
   return line.length > 80 ? `${line.slice(0, 77)}...` : line;
}

/** A `#(test)` note's finding, quoting its first line. */
function noteFinding(
   text: string,
   subject: string,
   at: DocumentLocation | undefined,
   code: string,
   message: string,
   rewrite?: string,
): AnnotationFinding {
   return {
      route: "test",
      outcome: "malformed",
      code,
      message: `\`${firstLine(text)}\` on ${subject}: ${message}`,
      ...(rewrite ? { rewrite } : {}),
      subject,
      ...(at ? { at } : {}),
   };
}

/**
 * Parse one `#(test)` note, wherever it is: its tag, and the findings that
 * need no placement, `test-unparseable` and `test-unknown-key` (a key no
 * placement reads). Plain check mode reads a test file's notes this way, with
 * no compile; {@link readTestNote} starts here.
 */
export function parseTestNote(
   text: string,
   subject: string,
   at?: DocumentLocation,
): { tag?: Tag; findings: AnnotationFinding[] } {
   const findings: AnnotationFinding[] = [];
   const finding = (code: string, message: string, rewrite?: string) =>
      findings.push(noteFinding(text, subject, at, code, message, rewrite));
   const [payload] = payloadsOnRoute([text.trimStart()], "test");
   if (payload === undefined) return { findings };
   const { tag, messages } = parseBounded([`# ${payload}`]);
   if (!tag || messages.length > 0) {
      const commas = /\bcases\s*=/.test(payload)
         ? "; the elements of a `cases=[…]` list are separated by commas"
         : "";
      finding(
         TEST_UNPARSEABLE_CODE,
         `does not parse (${messages[0] ?? "unreadable"}), so the test it declares cannot be read${commas}`,
         "fix the note's syntax: `key=value` pairs, rows written `{ col=1 }`, list elements separated by commas",
      );
      return { findings };
   }
   for (const { path, near, group } of unreadRouteKeys(tag, "test", {
      keys: ROUTE_KEYS,
   })) {
      finding(
         TEST_UNKNOWN_KEY_CODE,
         `\`${path}=\` is not a key \`#(test)\` reads, so it checks nothing${near ? ` (did you mean \`${near}=\`?)` : ""}`,
         group
            ? `write one of ${[...ROUTE_GROUPS[group]].map((k) => `\`${group}.${k}\``).join(", ")}`
            : 'remove it, or name a custom check with `use="<view>"`',
      );
   }
   return { tag, findings };
}

/**
 * Read one `#(test)` note on `subject` at `placement`. A note at a placement
 * the route does not attach to is the registry's `test-invalid`
 * (annotation_placement.ts): this reader is never asked about it.
 */
export function readTestNote(
   text: string,
   placement: TestPlacement,
   subject: string,
   at?: DocumentLocation,
): TestNoteReading {
   const findings: AnnotationFinding[] = [];
   const invalid = (message: string, rewrite?: string) =>
      findings.push(
         noteFinding(text, subject, at, TEST_INVALID_CODE, message, rewrite),
      );

   // The parse and the keys no placement reads, then keys this placement
   // does not read.
   const parsed = parseTestNote(text, subject, at);
   findings.push(...parsed.findings);
   const tag = parsed.tag;
   if (!tag) return { tests: [], findings };
   const here = keysAt(placement);
   const value = tagValue(tag) as Record<string, unknown>;
   for (const key of Object.keys(value)) {
      if (!ROUTE_KEYS.has(key) || here.has(key)) continue;
      // `unique` and `relationships` are read on both, in different forms.
      if (placement === "measure" && keysAt("dimension").has(key)) {
         // A measure is one value per query: row checks belong on a dimension.
         invalid(
            `\`${key}\` checks a dimension's values, and a measure is one value per query`,
            "write it on the dimension the measure aggregates, or test the measure with `range.*`, `not_null` or a named query",
         );
         continue;
      }
      invalid(
         `\`${key}=\` belongs on ${whereKeyBelongs(key)}, not on ${placementWord(placement)}`,
         placement === "query"
            ? "test a field on the field itself, or write the check as the named query's own query"
            : `move it to ${whereKeyBelongs(key)}`,
      );
   }
   if (findings.length > 0) return { tests: [], findings };

   // The options every test of the note shares.
   const str = (key: string): string | undefined => {
      const v = value[key];
      if (v === undefined) return undefined;
      if (typeof v !== "string") {
         invalid(`\`${key}=\` takes a quoted string`);
         return undefined;
      }
      return v;
   };
   const oneOf = <T extends string>(
      key: string,
      allowed: readonly T[],
   ): T | undefined => {
      const v = str(key);
      if (v === undefined) return undefined;
      if (!(allowed as readonly string[]).includes(v)) {
         invalid(
            `\`${key}="${v}"\` is not one of ${allowed.map((a) => `"${a}"`).join(", ")}`,
         );
         return undefined;
      }
      return v as T;
   };
   const count = (key: string, v: unknown, min = 0): number | undefined => {
      if (v === undefined) return undefined;
      if (typeof v !== "number" || !Number.isInteger(v) || v < min) {
         invalid(`\`${key}=\` takes a whole number of at least ${min}`);
         return undefined;
      }
      return v;
   };

   const words = <T extends string>(key: string) => wordsOf<T>(placement, key);
   const on = oneOf("on", words<TestDeclaration["on"]>("on"));
   const severity =
      oneOf("severity", words<TestDeclaration["severity"]>("severity")) ??
      "error";
   const audienceWritten = oneOf(
      "audience",
      words<TestDeclaration["audience"]>("audience"),
   );
   const runAsWritten = oneOf(
      "run_as",
      words<TestDeclaration["runAs"]>("run_as"),
   );
   const maxFailures = count("max_failures", value.max_failures) ?? 0;
   const limit = count("limit", value.limit, 1) ?? 10;
   const name = str("name");
   const description = str("description");
   const where = placement === "query" ? undefined : str("where");
   const tags = readStringList("tags", value.tags, invalid) ?? [];

   const setup = readSetup(value, invalid);

   const base = {
      subject,
      placement,
      severity,
      maxFailures,
      limit,
      ...(where !== undefined ? { where } : {}),
      tags,
      ...(description !== undefined ? { description } : {}),
      audience:
         audienceWritten ??
         (severity === "error"
            ? ("readers" as const)
            : ("maintainers" as const)),
      audienceWritten: audienceWritten !== undefined,
      ...(at ? { at } : {}),
   };

   const tests: TestDeclaration[] = [];
   if (placement === "query") {
      const cases = value.cases;
      const use = str("use");
      // One test per note: a `use=` query is its own check, never beside an
      // expectation or cases, which would otherwise be dropped unread.
      if (
         use !== undefined &&
         (value.expect !== undefined || cases !== undefined)
      ) {
         invalid(
            `\`use=\` names the query that returns the failing rows, so it takes no ${value.expect !== undefined ? "`expect.*`" : "`cases=`"}`,
            "write the use= check and the expectation as two #(test) lines",
         );
         return { tests: [], findings };
      }
      if (cases !== undefined) {
         if (!Array.isArray(cases) || cases.length === 0) {
            invalid('`cases=` takes a list of cases, each `{ id="…" … }`');
         } else {
            const seen = new Set<string>();
            cases.forEach((raw, index) => {
               if (!isPlainObject(raw)) {
                  invalid(`case ${index + 1} is not a \`{ … }\` object`);
                  return;
               }
               const id = raw.id;
               if (typeof id !== "string" || id.length === 0) {
                  invalid(`case ${index + 1} has no \`id="…"\``);
                  return;
               }
               if (seen.has(id)) {
                  invalid(
                     `two cases have the id \`${id}\``,
                     "give each case its own id",
                  );
                  return;
               }
               seen.add(id);
               if (
                  raw.description !== undefined &&
                  typeof raw.description !== "string"
               ) {
                  invalid(
                     `case \`${id}\` sets \`description=\` to something other than a quoted string`,
                  );
                  return;
               }
               for (const key of Object.keys(raw)) {
                  if (CASE_KEYS.has(key)) continue;
                  const near = nearestKey(key, CASE_KEYS);
                  invalid(
                     `case \`${id}\` sets \`${key}=\`, which a case does not take${near ? ` (did you mean \`${near}=\`?)` : ""}`,
                     `a case takes ${[...CASE_KEYS]
                        // malloy-text: key names shown in a finding's message, never compiled
                        .map((k) => `\`${k}\``)
                        .join(", ")}; write other keys beside \`cases=\``,
                  );
               }
               // A case's groups are closed like the note's own: an
               // unknown `expect.*` or `tolerance.*` would check nothing.
               for (const [group, allowed] of Object.entries(ROUTE_GROUPS)) {
                  const inner = raw[group];
                  if (!CASE_KEYS.has(group) || !isPlainObject(inner)) continue;
                  for (const key of Object.keys(inner)) {
                     if (allowed.has(key)) continue;
                     const near = nearestKey(key, allowed);
                     invalid(
                        `case \`${id}\` sets \`${group}.${key}=\`, which is not a key \`#(test)\` reads${near ? ` (did you mean \`${group}.${near}=\`?)` : ""}`,
                        `write one of ${[...allowed]
                           .map((k) => `\`${group}.${k}\``)
                           .join(", ")}`,
                     );
                  }
               }
               const merged = { ...value, ...raw };
               const caseSetup = mergeSetup(
                  setup,
                  readSetup(raw, invalid),
                  raw.fixture_rows !== undefined,
               );
               const expect = readExpectation(
                  merged,
                  invalid,
                  `case \`${id}\``,
               );
               if (!expect) return;
               tests.push(
                  queryTest(base, {
                     name: `${name ?? subject}[${id}]`,
                     expect,
                     setup: caseSetup,
                     on,
                     runAsWritten,
                     caseId: id,
                     description:
                        typeof raw.description === "string"
                           ? raw.description
                           : description,
                  }),
               );
            });
         }
      } else if (use !== undefined) {
         tests.push(
            fieldTest(
               base,
               { kind: "use", target: use },
               {
                  name: name ?? `${subject}.${use}`,
                  setup,
                  on: on ?? "fixtures",
                  onWritten: on !== undefined,
                  runAsWritten,
               },
            ),
         );
      } else {
         const expect = readExpectation(value, invalid, "the test");
         if (expect) {
            tests.push(
               queryTest(base, {
                  name: name ?? subject,
                  expect,
                  setup,
                  on,
                  runAsWritten,
                  description,
               }),
            );
         }
      }
   } else {
      const checks = readChecks(placement, value, invalid);
      if (checks.length === 0 && findings.length === 0) {
         invalid(
            placement === "source"
               ? 'it declares no check: write `unique=[…]`, `rows.min=`, `recency.field=` with `recency.max_age=`, `relationships.fields=` with `relationships.to=`, or `use="<view>"`'
               : 'it declares no check: write `unique`, `not_null`, `accepted_values=[…]`, `relationships="<source>.<field>"`, `range.min=`/`range.max=`, or `use="<view>"`',
         );
      }
      if (name !== undefined && checks.length > 1) {
         invalid(
            "`name=` names one test, and this note declares several",
            "write each check on its own `#(test)` line",
         );
      }
      for (const check of checks) {
         tests.push(
            fieldTest(base, check, {
               name: name ?? `${subject}.${checkWord(check)}`,
               setup,
               on: on ?? "both",
               onWritten: on !== undefined,
               runAsWritten,
            }),
         );
      }
   }

   // D6: a `#(secure)` given is checked by the runner, which knows the givens.
   for (const t of tests) {
      if (t.setup.skip !== undefined && t.setup.xfail !== undefined) {
         invalid(
            "`skip=` and `xfail=` together",
            "a skipped test does not run; keep one",
         );
         break;
      }
   }
   return { tests: findings.length > 0 ? [] : tests, findings };
}

function placementWord(p: TestPlacement): string {
   return p === "query" ? "a named query" : `a ${p}`;
}

/** The word a check's derived name ends in: `orders.order_id.unique`. */
function checkWord(check: FieldCheck): string {
   return check.kind === "use" ? check.target : check.kind;
}

type Invalid = (message: string, rewrite?: string) => void;

function readStringList(
   key: string,
   v: unknown,
   invalid: Invalid,
): string[] | undefined {
   if (v === undefined) return undefined;
   // A single value stands for a one-item list, never split
   // (annotation-rules.md).
   const list: unknown = typeof v === "string" ? [v] : v;
   if (!Array.isArray(list) || list.some((x) => typeof x !== "string")) {
      invalid(
         `\`${key}=\` takes a list of quoted strings: \`${key}=["a", "b"]\``,
      );
      return undefined;
   }
   return list as string[];
}

/** `givens.*`, fixtures, a clock, `skip`, `xfail` and a tolerance. */
function readSetup(
   value: Record<string, unknown>,
   invalid: Invalid,
): TestSetup {
   const setup: TestSetup = { givens: {}, fixtureRows: [], tolerance: {} };
   if (value.givens !== undefined) {
      if (!isPlainObject(value.givens)) {
         invalid('`givens` takes named values: `givens.REGION="emea"`');
      } else {
         for (const [name, v] of Object.entries(value.givens)) {
            if (isScalar(v)) setup.givens[name] = v;
            else if (Array.isArray(v) && v.every(isScalar)) {
               setup.givens[name] = v as unknown as TestScalar;
            } else invalid(`\`givens.${name}=\` takes a value, not a group`);
         }
      }
   }
   if (value.fixtures !== undefined) {
      if (typeof value.fixtures !== "string" || value.fixtures === "") {
         invalid('`fixtures=` names a fixture set: `fixtures="small_shop"`');
      } else setup.fixtures = value.fixtures;
   }
   if (value.fixture_rows !== undefined) {
      const rows = value.fixture_rows;
      const ok =
         Array.isArray(rows) &&
         rows.every(
            (r) =>
               isPlainObject(r) &&
               typeof r.table === "string" &&
               Array.isArray(r.rows) &&
               r.rows.every(
                  (row) =>
                     isPlainObject(row) &&
                     Object.values(flatRow(row)).every(isScalar),
               ),
         );
      if (!ok) {
         invalid(
            '`fixture_rows=` takes a list of `{ table="<connection>.<table>" rows=[{ col=1 }] }`, each cell one value, not a list',
         );
      } else {
         setup.fixtureRows = (rows as Record<string, unknown>[]).map((r) => ({
            table: r.table as string,
            rows: (r.rows as Record<string, unknown>[]).map(
               (row) => flatRow(row) as TestRow,
            ),
         }));
      }
   }
   if (value.now !== undefined) {
      const now = value.now;
      const ms =
         now instanceof Date
            ? now.getTime()
            : typeof now === "string"
              ? (parseInstant(now) ?? NaN)
              : NaN;
      if (Number.isNaN(ms)) {
         invalid(
            '`now=` takes an ISO timestamp with its zone: `now="2026-03-01T09:00:00Z"`',
         );
      } else setup.now = new Date(ms).toISOString();
   }
   if (value.timezone !== undefined) {
      if (typeof value.timezone !== "string" || !validZone(value.timezone)) {
         invalid(`\`timezone=\` takes an IANA zone such as "Europe/Berlin"`);
      } else setup.timezone = value.timezone;
   }
   for (const key of ["skip", "xfail"] as const) {
      const v = value[key];
      if (v === undefined) continue;
      if (typeof v !== "string" || v.trim() === "") {
         invalid(
            `\`${key}\` needs a reason: \`${key}="<why>"\``,
            "a reason tells the next reader when it can come out",
         );
      } else setup[key] = v;
   }
   if (value.tolerance !== undefined) {
      const t = value.tolerance;
      if (!isPlainObject(t)) {
         invalid(
            "write `tolerance.abs=` or `tolerance.rel=`: a bare `tolerance=` says neither",
         );
      } else {
         for (const k of ["abs", "rel"] as const) {
            if (t[k] === undefined) continue;
            // A number too long for a double reads as Infinity, which would
            // accept any difference.
            if (
               typeof t[k] !== "number" ||
               !Number.isFinite(t[k]) ||
               (t[k] as number) < 0
            ) {
               invalid(
                  `\`tolerance.${k}=\` takes a finite number of at least 0`,
               );
            } else setup.tolerance[k] = t[k] as number;
         }
      }
   }
   return setup;
}

/**
 * A case's setup over its test's: a case's own key replaces the default.
 * `rowsWritten` says the case wrote `fixture_rows=`, so an empty list there
 * replaces the test's rows rather than inheriting them.
 */
function mergeSetup(
   base: TestSetup,
   over: TestSetup,
   rowsWritten: boolean,
): TestSetup {
   return {
      givens: { ...base.givens, ...over.givens },
      fixtures: over.fixtures ?? base.fixtures,
      fixtureRows: rowsWritten ? over.fixtureRows : base.fixtureRows,
      now: over.now ?? base.now,
      timezone: over.timezone ?? base.timezone,
      skip: over.skip ?? base.skip,
      xfail: over.xfail ?? base.xfail,
      tolerance: { ...base.tolerance, ...over.tolerance },
   } as TestSetup;
}

function readExpectation(
   value: Record<string, unknown>,
   invalid: Invalid,
   what: string,
): Expectation | undefined {
   const expect = value.expect;
   if (!isPlainObject(expect)) {
      invalid(
         `${what} has no expectation: write one of \`expect.rows=[{…}]\`, \`expect.file="<csv>"\`, \`expect.empty\`, or a refusal, \`expect.refused="<outcome>"\``,
      );
      return undefined;
   }
   const results = ["rows", "file", "empty"].filter(
      (k) => expect[k] !== undefined,
   );
   const refusal = ["refused", "error"].filter((k) => expect[k] !== undefined);
   if (results.length > 0 && refusal.length > 0) {
      invalid(
         `${what} expects both a result (\`expect.${results[0]}\`) and a refusal (\`expect.${refusal[0]}\`)`,
         "a query either answers or is refused: keep one",
      );
      return undefined;
   }
   if (results.length > 1) {
      invalid(
         `${what} writes ${results.map((k) => `\`expect.${k}\``).join(" and ")}`,
         "write exactly one expectation",
      );
      return undefined;
   }
   if (refusal.length > 0) {
      const outcome = expect.refused;
      const error = expect.error;
      if (outcome !== undefined) {
         const outcomes = wordsOf("query", "expect.refused");
         if (typeof outcome !== "string" || !outcomes.includes(outcome)) {
            invalid(
               `\`expect.refused=\` takes ${outcomes.map((o) => `"${o}"`).join(", ")}, as the access record names them`,
            );
            return undefined;
         }
      }
      if (error !== undefined && typeof error !== "string") {
         invalid("`expect.error=` takes an error code in quotes");
         return undefined;
      }
      return {
         kind: "refused",
         ...(typeof outcome === "string" ? { outcome } : {}),
         ...(typeof error === "string" ? { error } : {}),
      };
   }
   if (expect.rows !== undefined) {
      const rows = expect.rows;
      if (!Array.isArray(rows) || !rows.every(isPlainObject)) {
         invalid(
            '`expect.rows=` takes a list of rows: `expect.rows=[{ region="emea" revenue=42.5 }]`',
         );
         return undefined;
      }
      const out = (rows as Record<string, unknown>[]).map((r) => flatRow(r));
      if (out.some((r) => Object.values(r).some((v) => !isScalar(v)))) {
         invalid(
            "a row in `expect.rows=` holds a list or a group; a row holds values",
         );
         return undefined;
      }
      return { kind: "rows", rows: out as TestRow[] };
   }
   if (expect.file !== undefined) {
      if (typeof expect.file !== "string" || !expect.file.endsWith(".csv")) {
         invalid(
            '`expect.file=` names a CSV in the package: `expect.file="tests/expected/by_region.csv"`',
         );
         return undefined;
      }
      if (leavesPackage(expect.file)) {
         invalid(
            `\`expect.file="${expect.file}"\` is outside the package; a golden file lives in the package`,
            'name it from the package root: `expect.file="tests/expected/by_region.csv"`',
         );
         return undefined;
      }
      return { kind: "file", file: expect.file };
   }
   if (expect.empty !== true) {
      invalid("`expect.empty` is a flag: write it bare");
      return undefined;
   }
   return { kind: "empty" };
}

function readChecks(
   placement: TestPlacement,
   value: Record<string, unknown>,
   invalid: Invalid,
): FieldCheck[] {
   const checks: FieldCheck[] = [];
   const flag = (key: string) => {
      const v = value[key];
      if (v === undefined) return false;
      if (v !== true) {
         invalid(`\`${key}\` is a flag on a field: write it bare`);
         return false;
      }
      return true;
   };
   const bound = (
      group: string,
   ): { min?: number; max?: number } | undefined => {
      const g = value[group];
      if (g === undefined) return undefined;
      if (!isPlainObject(g)) {
         invalid(`write \`${group}.min=\` and/or \`${group}.max=\``);
         return undefined;
      }
      const out: { min?: number; max?: number } = {};
      for (const k of ["min", "max"] as const) {
         if (g[k] === undefined) continue;
         if (typeof g[k] !== "number" || !Number.isFinite(g[k])) {
            invalid(`\`${group}.${k}=\` takes a finite number`);
            return undefined;
         }
         out[k] = g[k] as number;
      }
      if (out.min === undefined && out.max === undefined) {
         invalid(`write \`${group}.min=\` and/or \`${group}.max=\``);
         return undefined;
      }
      if (out.min !== undefined && out.max !== undefined && out.min > out.max) {
         invalid(`\`${group}.min=\` is above \`${group}.max=\``);
         return undefined;
      }
      return out;
   };

   if (placement === "source") {
      if (value.unique !== undefined) {
         const fields = readStringList("unique", value.unique, invalid);
         if (value.unique === true) {
            invalid(
               'on a source, `unique` names its key: `unique=["snapshot_date", "order_id"]`',
               "or write `unique` bare on the key's dimension",
            );
         } else if (fields && fields.length === 0) {
            invalid('`unique=[]` names no column: `unique=["order_id"]`');
         } else if (fields) {
            checks.push({ kind: "unique", fields });
         }
      }
      if (value.not_null === true) {
         invalid(
            'on a source, `not_null` names its columns: `not_null=["order_id", "amount"]`',
            "or write `not_null` bare on the field",
         );
      } else if (value.not_null !== undefined) {
         const fields = readStringList("not_null", value.not_null, invalid);
         if (fields && fields.length === 0) {
            invalid('`not_null=[]` names no column: `not_null=["order_id"]`');
         } else if (fields) {
            checks.push({ kind: "not_null", fields });
         }
      }
      const rows = bound("rows");
      if (rows) {
         if (
            [rows.min, rows.max].some(
               (n) => n !== undefined && (!Number.isInteger(n) || n < 0),
            )
         ) {
            invalid("`rows.min=` and `rows.max=` take whole numbers");
         } else checks.push({ kind: "rows", ...rows });
      }
      if (value.recency !== undefined) {
         const r = value.recency;
         const field = isPlainObject(r) ? r.field : undefined;
         const maxAge = isPlainObject(r) ? r.max_age : undefined;
         const ms =
            typeof maxAge === "string" ? parseDuration(maxAge) : undefined;
         if (typeof field !== "string") {
            invalid(
               'recency names its time field: `recency.field="loaded_at"`',
            );
         } else if (ms === undefined) {
            invalid(
               'recency takes its bound as a duration, a whole number and one unit: `recency.max_age="24h"` (s, m, h, d or w)',
            );
         } else {
            checks.push({
               kind: "recency",
               field,
               maxAgeMs: ms,
               maxAge: maxAge as string,
            });
         }
      }
      if (value.relationships !== undefined) {
         const r = value.relationships;
         const fields = isPlainObject(r)
            ? readStringList("relationships.fields", r.fields, invalid)
            : undefined;
         const to = isPlainObject(r)
            ? readStringList("relationships.to", r.to, invalid)
            : undefined;
         if (!fields || !to || fields.length === 0) {
            invalid(
               'a source\'s relationship pairs its fields with the target\'s: `relationships.fields=["a","b"] relationships.to=["other.a","other.b"]`',
               'for one field, write `relationships="<source>.<field>"` on the field',
            );
         } else if (fields.length !== to.length) {
            invalid(
               "`relationships.fields=` and `relationships.to=` name different numbers of fields",
            );
         } else if (
            to.some((t) => !/^[^.]+\.[^.]+$/.test(t)) ||
            new Set(to.map((t) => t.split(".")[0])).size !== 1
         ) {
            invalid(
               "`relationships.to=` names fields of one source, each `<source>.<field>`",
            );
         } else {
            checks.push({ kind: "relationships", fields, to });
         }
      }
   } else {
      if (flag("unique")) checks.push({ kind: "unique" });
      if (flag("not_null")) checks.push({ kind: "not_null" });
      if (value.accepted_values !== undefined) {
         // A single value stands for a one-item list (annotation-rules.md).
         const values =
            typeof value.accepted_values === "string"
               ? [value.accepted_values]
               : value.accepted_values;
         if (
            !Array.isArray(values) ||
            values.length === 0 ||
            !values.every(isScalar)
         ) {
            invalid(
               '`accepted_values=` takes a list of values: `accepted_values=["emea", "amer"]`',
            );
         } else
            checks.push({
               kind: "accepted_values",
               values: values as TestScalar[],
            });
      }
      if (value.relationships !== undefined) {
         const r = value.relationships;
         if (typeof r !== "string" || !/^[^.]+\.[^.]+$/.test(r)) {
            invalid(
               '`relationships=` names one field of another source: `relationships="customers.customer_id"`',
            );
         } else checks.push({ kind: "relationships", to: [r] });
      }
      const range = bound("range");
      if (range) checks.push({ kind: "range", ...range });
   }
   if (typeof value.use === "string") {
      checks.push({ kind: "use", target: value.use });
   } else if (value.use !== undefined) {
      invalid('`use=` names a view of the source: `use="negative_totals"`');
   }
   return checks;
}

type Base = Omit<
   TestDeclaration,
   | "name"
   | "check"
   | "on"
   | "onWritten"
   | "runAs"
   | "runAsWritten"
   | "setup"
   | "caseId"
>;

function queryTest(
   base: Base,
   o: {
      name: string;
      expect: Expectation;
      setup: TestSetup;
      on: TestDeclaration["on"] | undefined;
      runAsWritten: "system" | "caller" | undefined;
      caseId?: string;
      description?: string;
   },
): TestDeclaration {
   // D6: a test whose intent needs the gates runs as a caller.
   const runAs =
      o.runAsWritten ?? (o.expect.kind === "refused" ? "caller" : "system");
   const { description: _d, ...rest } = base;
   return {
      ...rest,
      ...(o.description !== undefined ? { description: o.description } : {}),
      name: o.name,
      check: { kind: "query", expect: o.expect },
      on: o.on ?? "fixtures",
      onWritten: o.on !== undefined,
      runAs,
      runAsWritten: o.runAsWritten !== undefined,
      setup: o.setup,
      ...(o.caseId !== undefined ? { caseId: o.caseId } : {}),
   };
}

function fieldTest(
   base: Base,
   check: FieldCheck,
   o: {
      name: string;
      setup: TestSetup;
      on: TestDeclaration["on"];
      onWritten: boolean;
      runAsWritten: "system" | "caller" | undefined;
   },
): TestDeclaration {
   return {
      ...base,
      name: o.name,
      check: { kind: "field", check },
      on: o.on,
      onWritten: o.onWritten,
      runAs: o.runAsWritten ?? "system",
      runAsWritten: o.runAsWritten !== undefined,
      setup: o.setup,
   };
}

/**
 * Every `test-invalid` for two tests with one name among `tests` (D4): a
 * package version names each test once.
 */
export function duplicateNameFindings(
   tests: readonly TestDeclaration[],
): AnnotationFinding[] {
   const byName = new Map<string, TestDeclaration[]>();
   for (const t of tests) {
      const list = byName.get(t.name) ?? [];
      list.push(t);
      byName.set(t.name, list);
   }
   const out: AnnotationFinding[] = [];
   for (const [name, list] of byName) {
      if (list.length < 2) continue;
      for (const t of list.slice(1)) {
         out.push({
            route: "test",
            outcome: "malformed",
            code: TEST_INVALID_CODE,
            message: `two tests are named \`${name}\``,
            rewrite: `give the second one its own \`name="${name}_2"\``,
            subject: t.subject,
            ...(t.at ? { at: t.at } : {}),
         });
      }
   }
   return out;
}
