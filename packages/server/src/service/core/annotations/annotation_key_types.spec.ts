// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The registry's typed keys (`RouteSpec.keyTypes`) against the readers. The
 * reference page's key list is generated from them, so a reader that takes
 * or refuses a key, or a value, other than the registry says fails here,
 * rather than drifting from the page while every other spec stays green.
 *
 * For each typed key: a value of its type, beside the keys it needs, loads
 * (or is refused with exactly its `refusedAs` code); a value of another type
 * does not (unless the key is `unchecked`, when it still loads); a required
 * key left out does not; and on a view or a named query, a key marked
 * `onResult` is refused there with that code. Each route is asked through
 * its real check: a package load where the load is the only place every
 * check runs, its own reader otherwise.
 */

import {
   afterAll,
   afterEach,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { installSettings } from "../../../test_helpers/settings_env";
import {
   usePackageLoadPool,
   writePackageFiles,
} from "../../../test_helpers/temp_package";
import { Environment } from "../../environment/environment";
import { scanExtracts } from "../../extracts/extract_scan";
import { filterNoteFindings } from "../../governance/filter";
import {
   PUBLISHER_ROUTES,
   type KeySpec,
   type KeyValue,
} from "./annotation_reader";
import { readColumnNote } from "./column_note";
import { dbmetaNoteFindings } from "./dbmeta_note";
import {
   TEST_INVALID_CODE,
   TEST_PLACEMENTS,
   TEST_UNKNOWN_KEY_CODE,
   type TestPlacement,
} from "./test_keys";
import { readTestNote } from "../../testing/test_note";

/** Every route whose payload is a closed tag, but for retired spellings. */
const TYPED_ROUTES = Object.entries(PUBLISHER_ROUTES).filter(
   ([, spec]) =>
      spec.payload === "tag" &&
      spec.keys !== undefined &&
      !spec.reserved &&
      !spec.retired,
);

/** A typed table's top-level keys. */
const topKeys = (types: Readonly<Record<string, KeySpec>> | undefined) =>
   Object.keys(types ?? {}).map((p) => p.split(".")[0]);

describe("every closed tag route types its keys", () => {
   for (const [route, spec] of TYPED_ROUTES) {
      if (spec.keyTypesByPlacement) {
         const byPlacement = spec.keyTypesByPlacement;
         it(`#(${route}): every placement it attaches to types its own keys, and only those`, () => {
            expect(Object.keys(byPlacement).sort()).toEqual(
               [...spec.attachesTo].sort(),
            );
         });
         it(`#(${route}): its typed paths, on every placement, are its keys and groups`, () => {
            const paths = new Set([
               ...Object.keys(spec.keyTypes ?? {}),
               ...Object.values(byPlacement).flatMap((t) =>
                  Object.keys(t ?? {}),
               ),
            ]);
            // Every path is a key, or a member of its key's group.
            for (const p of paths) {
               const [key, member] = p.split(".");
               expect([p, spec.keys?.has(key)]).toEqual([p, true]);
               if (member !== undefined) {
                  expect([p, spec.groups?.[key]?.has(member)]).toEqual([
                     p,
                     true,
                  ]);
               }
            }
            // Every key and every group member is typed somewhere.
            const keys = new Set([...paths].map((p) => p.split(".")[0]));
            expect([...(spec.keys ?? [])].filter((k) => !keys.has(k))).toEqual(
               [],
            );
            for (const [group, members] of Object.entries(spec.groups ?? {})) {
               for (const m of members) {
                  expect([`${group}.${m}`, paths.has(`${group}.${m}`)]).toEqual(
                     [`${group}.${m}`, true],
                  );
               }
            }
         });
         it(`#(${route}): a key every placement takes is typed once, on none of them`, () => {
            const shared = new Set(topKeys(spec.keyTypes));
            for (const [placement, types] of Object.entries(byPlacement)) {
               expect([
                  placement,
                  topKeys(types).filter((k) => shared.has(k)),
               ]).toEqual([placement, []]);
            }
         });
         continue;
      }
      it(`#(${route}): its typed paths are its keys and groups`, () => {
         const expected = [...(spec.keys ?? [])].flatMap((key) => {
            const group = spec.groups?.[key];
            return group ? [...group].map((k) => `${key}.${k}`) : [key];
         });
         expect(Object.keys(spec.keyTypes ?? {}).sort()).toEqual(
            expected.sort(),
         );
      });
   }
});

// ---------------------------------------------------------------------------
// The checks each route is asked through.

/** The codes a check reports on a note: none when it is read cleanly. */
type Check = (
   fragment: string,
   on: "source" | "view" | "query",
) => Promise<string[]>;

const ROWS = `duckdb.sql("""SELECT * FROM (VALUES (1, 'A', 10, TIMESTAMP '2024-01-01')) AS t(id, category, amount, ts)""")`;
const HEADER = `##! experimental { persistence composite_sources }\n`;

let root: string;
beforeEach(() => {
   root = fs.realpathSync(
      fs.mkdtempSync(path.join(os.tmpdir(), "annotation-key-types-")),
   );
});
afterEach(() => {
   fs.rmSync(root, { recursive: true, force: true });
});

/** The `[code]`s a package load fails with: none when it loads. */
async function loadCodes(model: string): Promise<string[]> {
   const envPath = path.join(root, `env${Math.random().toString(36).slice(2)}`);
   writePackageFiles(
      path.join(envPath, "pkg"),
      { "model.malloy": model },
      { manifest: { name: "pkg", description: "fixture" } },
   );
   const env = await Environment.create("testEnv", envPath, []);
   try {
      await env.addPackage("pkg");
      return [];
   } catch (error) {
      const message = (error as Error).message;
      const codes = [...message.matchAll(/\[([a-z0-9-]+)\]/g)].map((m) => m[1]);
      return codes.length > 0 ? codes : [`uncoded: ${message}`];
   }
}

/** A note on a view, or on a named query. */
const onResult = (note: string, on: "view" | "query") =>
   on === "view"
      ? `${HEADER}source: orders is ${ROWS} extend {\n  measure: total is amount.sum()\n  ${note}\n  view: by_category is { group_by: category; aggregate: total }\n}\n`
      : `${HEADER}source: orders is ${ROWS}\n${note}\nquery: by_category is orders -> { group_by: category; aggregate: total is amount.sum() }\n`;

const CHECKS: Record<string, Check> = {
   materialize: (fragment, on) =>
      loadCodes(
         on !== "source"
            ? onResult(`#(materialize) ${fragment}`, on)
            : `${HEADER}source: raw is ${ROWS}\n#(materialize) ${fragment}\nsource: orders is raw extend { join_one: other is raw on id = other.id }\n`,
      ),
   rollup: (fragment) =>
      loadCodes(
         `${HEADER}source: orders is ${ROWS} extend {\n  #(rollup) ${fragment}\n  measure: total is amount.sum()\n}\n`,
      ),
   "@": (fragment, on) =>
      loadCodes(
         on !== "source"
            ? onResult(`#@ ${fragment}`, on)
            : `${HEADER}source: raw is ${ROWS}\n#@ ${fragment}\nsource: daily is raw -> { group_by: category; aggregate: total is amount.sum() }\n`,
      ),
   index: (fragment) =>
      loadCodes(
         `source: orders is ${ROWS} extend {\n  #(index) ${fragment}\n  dimension: kind is category\n}\n`,
      ),
   extract: async (fragment) => {
      const dir = path.join(root, `x${Math.random().toString(36).slice(2)}`);
      fs.mkdirSync(dir, { recursive: true });
      fs.writeFileSync(
         path.join(dir, "m.malloy"),
         `#(extract) ${fragment}\nquery: q is pg.table('public.orders') -> { select: id, ts, amount }\n`,
      );
      const scan = await scanExtracts({ packagePath: dir });
      return scan.findings.map((f) => f.code);
   },
   column: async (fragment) =>
      readColumnNote(`#(column) ${fragment}`).findings.map((f) => f.code),
   dbmeta: async (fragment) =>
      dbmetaNoteFindings(`#(dbmeta) ${fragment}`).map((f) => f.code),
   filter: async (fragment) =>
      filterNoteFindings(`#(filter) ${fragment}`, "source").map((f) => f.code),
};

/** Keys every note on the route carries, unless the key itself is asked. */
const BASE: Record<string, Record<string, string>> = {
   "@": { persist: "persist" },
   rollup: { grain: 'grain=["category"]' },
   extract: { into: 'into="credible.orders"' },
   filter: { dimension: "dimension=category", type: 'type="equal"' },
};

/** A value of a type, and one of another type. */
function samples(
   route: string,
   keyPath: string,
   value: KeyValue,
): { good: string; bad: string } {
   const column = keyPath === "merge_key" ? "id" : "ts";
   if (typeof value !== "string") {
      return { good: `${keyPath}="${value[0]}"`, bad: `${keyPath}="bogus"` };
   }
   switch (value) {
      case "string":
         return { good: `${keyPath}="orders_by"`, bad: `${keyPath}=5` };
      case "table":
         return route === "extract"
            ? {
                 good: `${keyPath}="credible.orders"`,
                 bad: `${keyPath}="orders"`,
              }
            : { good: `${keyPath}="orders_t"`, bad: `${keyPath}="a b"` };
      case "column":
         return {
            good: `${keyPath}="${column}"`,
            // No space inside: a space would split the note into words.
            bad: `${keyPath}=["${column}","id"]`,
         };
      case "columns":
         return { good: `${keyPath}=["${column}"]`, bad: `${keyPath}=[]` };
      case "fields":
         // A bare string, not a list. (An empty list is taken on
         // `#(materialize) inline=`.)
         return {
            good: `${keyPath}=["${route === "materialize" ? "other" : "category"}"]`,
            bad: `${keyPath}="category"`,
         };
      case "duration":
         return { good: `${keyPath}="2d"`, bad: `${keyPath}="2 parsecs"` };
      case "duration-or-number":
         return { good: `${keyPath}="2d"`, bad: `${keyPath}="soon"` };
      case "flag":
         return { good: keyPath, bad: `${keyPath}=@true` };
      case "properties":
         return {
            good: `${keyPath}.team="growth"`,
            bad: `${keyPath}.team=5`,
         };
      case "named-values":
         return {
            good: `${keyPath}.REGION="emea"`,
            bad: `${keyPath}.REGION.inner=1`,
         };
      case "integer":
         return { good: `${keyPath}=1`, bad: `${keyPath}=1.5` };
      case "number":
         return { good: `${keyPath}=1`, bad: `${keyPath}="one"` };
      case "strings":
         return { good: `${keyPath}=["a"]`, bad: `${keyPath}=[1]` };
      case "values":
         return { good: `${keyPath}=["a"]`, bad: `${keyPath}=[]` };
      case "rows":
         return { good: `${keyPath}=[{ a=1 }]`, bad: `${keyPath}="a"` };
      case "cases":
         return { good: `${keyPath}=[{ id="a" }]`, bad: `${keyPath}="a"` };
      case "fixture-rows":
         return {
            good: `${keyPath}=[{ table="duckdb.orders" rows=[{ id=1 }] }]`,
            bad: `${keyPath}="duckdb.orders"`,
         };
   }
}

/** The keys `key` needs, written with a value of each one's type. */
function needed(route: string, key: KeySpec): string[] {
   const types = PUBLISHER_ROUTES[route]?.keyTypes ?? {};
   return Object.entries(key.needs ?? {}).map(([needs, value]) =>
      value === '"<column>"'
         ? samples(route, needs, types[needs]?.value ?? "column").good
         : `${needs}=${value}`,
   );
}

/** The note: the route's base keys, but `keyPath`'s own, and `written`. */
function note(route: string, keyPath: string, written: string[]): string {
   const base = Object.entries(BASE[route] ?? {})
      .filter(([key]) => key !== keyPath)
      .map(([, text]) => text);
   return [...base, ...written].join(" ");
}

/** `codes` refuse the note with a code of a reader's, other than `but`. */
function refusedFor(codes: string[], but?: string): void {
   expect(codes.filter((c) => c.startsWith("uncoded"))).toEqual([]);
   expect(codes.filter((c) => c !== but).length).toBeGreaterThan(0);
}

const settings = installSettings({ env: {} });
usePackageLoadPool();
afterAll(() => settings.restore());

describe("the readers take and refuse what the typed keys say", () => {
   for (const [route, spec] of TYPED_ROUTES) {
      // A route typed by placement is asked placement by placement, below.
      if (spec.keyTypesByPlacement) continue;
      const check = CHECKS[route];
      it(`#(${route}) has a check`, () => expect(check).toBeDefined());
      if (!check) continue;
      for (const [keyPath, key] of Object.entries(spec.keyTypes ?? {})) {
         const label = `#(${route}) ${keyPath}=`;
         const word = route === "@" ? "persist" : route;
         const with_ = (written: string) => [...needed(route, key), written];
         const written = key.value
            ? samples(route, keyPath, key.value).good
            : `${keyPath}="x"`;
         if (key.onResult) {
            for (const on of ["view", "query"] as const) {
               it(`${label} on a ${on} is ${key.onResult}`, async () => {
                  const codes = await check(
                     note(route, keyPath, with_(written)),
                     on,
                  );
                  expect(codes).toContain(
                     key.onResult === "invalid"
                        ? `${word}-${on}-invalid`
                        : `${word}-retired-key`,
                  );
               }, 60000);
            }
         } else if (route === "materialize" && !key.refusedAs) {
            for (const on of ["view", "query"] as const) {
               it(`${label} is read on a ${on}`, async () => {
                  const codes = await check(
                     note(route, keyPath, with_(written)),
                     on,
                  );
                  expect(codes).toEqual([]);
               }, 60000);
            }
         }
         if (key.value === undefined) {
            const refusedAs = key.refusedAs;
            it(`${label} has a value type or a refusal`, () =>
               expect(refusedAs).toBeDefined());
            if (refusedAs === undefined) continue;
            // The `#@` route's keys are Publisher's only on a view or a
            // named query: on a source the whole line is `persist-retired`.
            const on = route === "@" ? "view" : "source";
            it(`${label} is refused as ${refusedAs} on a ${on}`, async () => {
               // A key refused whatever its value: any string stands in.
               const codes = await check(
                  note(route, keyPath, [`${keyPath}="x"`]),
                  on,
               );
               expect(codes).toContain(refusedAs);
            }, 60000);
            continue;
         }
         const { good, bad } = samples(route, keyPath, key.value);
         it(`${label} takes ${JSON.stringify(key.value)}`, async () => {
            const codes = await check(
               note(route, keyPath, with_(good)),
               "source",
            );
            expect(codes).toEqual(key.refusedAs ? [key.refusedAs] : []);
         }, 60000);
         // A flag refused whenever it is written (`#@ persist`) has no
         // value of another type to refuse.
         if (!(key.value === "flag" && key.refusedAs))
            it(`${label} ${key.unchecked ? "does not check" : "refuses"} a value of another type`, async () => {
               const codes = await check(
                  note(route, keyPath, with_(bad)),
                  "source",
               );
               if (key.unchecked) expect(codes).toEqual([]);
               // Refused for the value, not only for the key.
               else refusedFor(codes, key.refusedAs);
            }, 60000);
         if (key.required) {
            it(`${label} is required`, async () => {
               refusedFor(await check(note(route, keyPath, []), "source"));
            }, 60000);
         }
         for (const need of Object.keys(key.needs ?? {})) {
            it(`${label} is refused without ${need}=`, async () => {
               const others = needed(route, key).filter(
                  (text) => !text.startsWith(`${need}=`),
               );
               refusedFor(
                  await check(
                     note(route, keyPath, [...others, good]),
                     "source",
                  ),
               );
            }, 60000);
         }
      }
   }
});

// ---------------------------------------------------------------------------
// `#(test)`, typed by placement, asked through its reader at each placement.

/** A check each placement's note carries, unless the key itself is asked. */
const TEST_BASE: Record<TestPlacement, string> = {
   query: "expect.empty",
   dimension: "not_null",
   measure: "not_null",
   source: "rows.min=1",
};

/** A value each string key takes, where any string will not do. */
const TEST_STRINGS: Record<string, string> = {
   now: '"2026-03-01T09:00:00Z"',
   timezone: '"Europe/Berlin"',
   "expect.file": '"tests/expected/by_region.csv"',
   relationships: '"customers.customer_id"',
};

/** A value of the key's type, and one of another type. */
function testSamples(
   path: string,
   value: KeyValue,
): { good: string; bad: string } {
   if (value === "string") {
      return {
         good: `${path}=${TEST_STRINGS[path] ?? '"x"'}`,
         bad: `${path}=5`,
      };
   }
   // `@true` reads as the bare flag, so a string stands for another type.
   if (value === "flag") return { good: path, bad: `${path}="x"` };
   if (value === "fields") {
      return {
         good: `${path}=${path.endsWith(".to") ? '["customers.id"]' : '["id"]'}`,
         bad: `${path}=[1]`,
      };
   }
   return samples("test", path, value);
}

/** The codes `#(test)` reports on a note at a placement. */
function testCodes(placement: TestPlacement, written: string[]): string[] {
   return readTestNote(
      `#(test) ${written.join(" ")}`,
      placement,
      placement === "query" ? "q" : placement === "source" ? "o" : "o.x",
   ).findings.map((f) => f.code);
}

/** The note for `path`: the placement's base check, but where `path` is one. */
function testNote(
   placement: TestPlacement,
   path: string,
   key: KeySpec,
   written: string,
): string[] {
   const head = path.split(".")[0];
   const base = TEST_BASE[placement];
   // `use=` on a named query is its own test, beside no expectation.
   const keepBase =
      base.split(/[.=]/)[0] !== head &&
      !(placement === "query" && head === "use");
   const needs = Object.keys(key.needs ?? {}).map((need) => {
      const spec = typesAt(placement)[need];
      return testSamples(need, spec?.value ?? "string").good;
   });
   return [...(keepBase ? [base] : []), ...needs, written];
}

function typesAt(placement: TestPlacement): Record<string, KeySpec> {
   const spec = PUBLISHER_ROUTES.test;
   return { ...spec.keyTypes, ...spec.keyTypesByPlacement?.[placement] };
}

describe("#(test) takes and refuses what each placement's typed keys say", () => {
   it("is typed by placement", () => {
      expect(PUBLISHER_ROUTES.test.keyTypesByPlacement).toBeDefined();
   });
   for (const placement of TEST_PLACEMENTS) {
      const here = typesAt(placement);
      for (const [path, key] of Object.entries(here)) {
         const label = `#(test) ${path}= on a ${placement}`;
         if (key.value === undefined) {
            it(`${label} has a value type`, () =>
               expect(key.value).toBeDefined());
            continue;
         }
         const { good, bad } = testSamples(path, key.value);
         it(`${label} takes ${JSON.stringify(key.value)}`, () => {
            expect(
               testCodes(placement, testNote(placement, path, key, good)),
            ).toEqual([]);
         });
         it(`${label} refuses a value of another type`, () => {
            expect(
               testCodes(placement, testNote(placement, path, key, bad)),
            ).toContain(TEST_INVALID_CODE);
         });
         for (const need of Object.keys(key.needs ?? {})) {
            it(`${label} is refused without ${need}=`, () => {
               const note = testNote(placement, path, key, good).filter(
                  (text) => !text.startsWith(`${need}=`),
               );
               expect(testCodes(placement, note)).toContain(TEST_INVALID_CODE);
            });
         }
      }
      // A key another placement reads, written here, is misplaced.
      const keysHere = new Set(Object.keys(here).map((p) => p.split(".")[0]));
      const elsewhere = new Map<string, [string, KeySpec]>();
      for (const other of TEST_PLACEMENTS) {
         for (const [path, key] of Object.entries(typesAt(other))) {
            const head = path.split(".")[0];
            if (!keysHere.has(head) && !elsewhere.has(head)) {
               elsewhere.set(head, [path, key]);
            }
         }
      }
      for (const [head, [path, key]] of elsewhere) {
         it(`#(test) ${head} on a ${placement} is ${TEST_INVALID_CODE}`, () => {
            const { good } = testSamples(path, key.value ?? "string");
            expect(
               testCodes(placement, [TEST_BASE[placement], good]),
            ).toContain(TEST_INVALID_CODE);
         });
      }
      it(`#(test) a key no placement reads, on a ${placement}, is ${TEST_UNKNOWN_KEY_CODE}`, () => {
         expect(
            testCodes(placement, [TEST_BASE[placement], "bogus_key=1"]),
         ).toContain(TEST_UNKNOWN_KEY_CODE);
      });
   }
});
