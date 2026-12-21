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

/**
 * Closed tag routes whose keys are not typed yet. `#(test)` reads its keys by
 * placement (an expectation only on a named query, `unique=[…]` on a source
 * and a bare `unique` on a field), which one `keyTypes` entry per key cannot
 * say; it is typed when the route adopts the 0.29.0 annotation decisions D1
 * and D3 for 0.30.0 (docs/plans/0.30.0-plan.md, row TS-a). Shrink only.
 */
const UNTYPED_ROUTES: ReadonlySet<string> = new Set(["test"]);

/** Every route whose payload is a closed tag, but for retired spellings. */
const TYPED_ROUTES = Object.entries(PUBLISHER_ROUTES).filter(
   ([route, spec]) =>
      spec.payload === "tag" &&
      spec.keys !== undefined &&
      !spec.reserved &&
      !spec.retired &&
      !UNTYPED_ROUTES.has(route),
);

describe("every closed tag route types its keys", () => {
   for (const [route, spec] of TYPED_ROUTES) {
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
