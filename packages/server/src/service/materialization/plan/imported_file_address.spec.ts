// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
import {
   textAddressesOf,
   textAddressPackages,
} from "../../../test_helpers/text_address_packages";
import { compilePackageBuildPlan } from "./build_plan_compile";

/**
 * A stored table's address holds the text of every definition its own
 * reaches through imports, resolved as Malloy resolves a name: through a
 * file's `export { … }`. Every read is a `.table()`: a `.sql()` on the package's
 * own DuckDB folds the package's files into the address by itself.
 */

const CSV = "id,amount,category\n1,10,A\n2,200,B\n";
const TABLE = "duckdb.table('rows.csv')";
const GROUPS = "{ group_by: id, category }";

const stored = (query: string) => `#(materialize)\nsource: kept is ${query}\n`;

/**
 * Addresses of tables whose files the scan always read. A change of one
 * rebuilds that table on every server that upgrades: change it only on
 * purpose, and say so in the upgrade notes.
 */
const BASE = `source: base is ${TABLE} extend { dimension: c is id measure: n is count() view: v is { group_by: category aggregate: n } }\n`;
const GIVENS = "##! experimental.givens\n";
const PINNED: Record<
   string,
   { files: Record<string, string>; addresses: Record<string, string> }
> = {
   "a source": {
      files: {
         "m.malloy": 'import "b.malloy"\n' + stored(`base -> ${GROUPS}`),
      },
      addresses: {
         kept: "867f426633da68a003c78e67e2fbca8e770ada37a68f28a8802abe21cdd27cfb",
      },
   },
   "an extension's source, and a join": {
      files: {
         "m.malloy":
            'import "b.malloy"\n' +
            `source: mine is ${TABLE} extend { join_one: b is base on id = b.id }\n` +
            stored("mine -> { group_by: id, k is b.c }"),
      },
      addresses: {
         kept: "6511ef0d3b5522d314d8e2711f3f0991e469e9ca7d96c80b7b3ec3e05a6869d6",
      },
   },
   "a view": {
      files: {
         "m.malloy":
            'import "b.malloy"\nsource: mine is base extend {\n  #(materialize)\n  view: w is { group_by: c }\n}\n',
      },
      addresses: {
         mine__w__view:
            "2a7d689abecc5f887476d25bb6d119a535c7d5ec1399773203570accfa80e9f9",
      },
   },
   "a named query": {
      files: {
         "m.malloy":
            'import "b.malloy"\n#(materialize)\nquery: kept is base -> { group_by: c }\n',
      },
      addresses: {
         kept__query:
            "018e03d2d1adae3fb33d31550d31e67d0d449b32a024686b302a940d269c3cff",
      },
   },
   "a rollup": {
      files: {
         "m.malloy":
            'import "b.malloy"\nsource: mine is base extend {\n  #(rollup) grain=["category"]\n  measure: total is count()\n}\n',
      },
      addresses: {
         mine__rollup__category__0cce7468:
            "0c59c097c862fe410c29c75ef9a808adefb85edd8003859c0bb4998f464c835a",
      },
   },
   "a selective import's rename": {
      files: {
         "m.malloy":
            'import { r is base } from "b.malloy"\n' + stored(`r -> ${GROUPS}`),
      },
      addresses: {
         kept: "eb6e24f4e853b9b68185c4d7575b44bd07ce472c70eaada388d21a4e360fea48",
      },
   },
   "two files away": {
      files: {
         "mid.malloy": 'import "b.malloy"\nsource: up is base extend {}\n',
         "m.malloy": 'import "mid.malloy"\n' + stored(`up -> ${GROUPS}`),
      },
      addresses: {
         kept: "1bf313b41673471741d5e594043c6d8af1b17c45f391150b345b46fae994fcad",
      },
   },
   "a file that exports only its own": {
      files: {
         "mid.malloy":
            'import "b.malloy"\nsource: up is base extend {}\nexport { up }\n',
         "m.malloy": 'import "mid.malloy"\n' + stored(`up -> ${GROUPS}`),
      },
      addresses: {
         kept: "1bf313b41673471741d5e594043c6d8af1b17c45f391150b345b46fae994fcad",
      },
   },
   "names that name nothing, or something else": {
      files: {
         // Imported, and read by no table; its given shares a field's name.
         "other.malloy":
            GIVENS +
            `given: id2 :: number is 1\nsource: idle is ${TABLE}\nquery: q is idle -> { select: id }\n`,
         "m.malloy":
            GIVENS +
            'import "b.malloy"\nimport { r2 is idle } from "other.malloy"\nimport "other.malloy"\n' +
            "given: LEAST :: number is 0\n" +
            `source: mine is ${TABLE} extend {\n  join_one: duckdb is base on id = duckdb.id\n  dimension: other is id\n  dimension: id2 is id\n  where: amount > $LEAST\n}\n` +
            stored(
               "mine -> { group_by: other, id2, category is duckdb.category, idle_id is id }",
            ),
      },
      addresses: {
         kept: "ba94e3dd877cfedbc9856910684dbca320b4a4777ae9e822c996517e2e94c842",
      },
   },
};

describe("a stored table's address, over plain imports", () => {
   const packages = textAddressPackages();
   afterAll(() => packages.cleanup());
   for (const [name, { files, addresses }] of Object.entries(PINNED)) {
      it(`is pinned: ${name}`, async () => {
         const pkg = await packages.create(
            { "rows.csv": CSV, "b.malloy": BASE, ...files },
            "1.0.0",
            true,
         );
         expect(await textAddressesOf(pkg)).toEqual(addresses);
      });
   }
});

describe("what a stored table's address holds of its imports", () => {
   const packages = textAddressPackages();
   afterAll(() => packages.cleanup());
   const create = (files: Record<string, string>) =>
      packages.create({ "rows.csv": CSV, ...files }, "1.0.0", true);
   const kept = async (files: Record<string, string>) => {
      const address = (await textAddressesOf(await create(files))).kept;
      expect(address).toBeDefined();
      return address;
   };
   const raw = (where: string, name = "raw") =>
      `source: ${name} is ${TABLE} extend { where: ${where} }\n`;
   const MINE =
      "source: mine is raw extend { dimension: c is id }\n" +
      stored(`mine -> ${GROUPS}`);
   const EXPORT_RAW = "export { raw }\n";

   /** The files between `b.malloy`, which declares `raw`, and the table's. */
   const EXPORTED: Record<string, Record<string, string>> = {
      "a file that exports it": {
         "mid.malloy": 'import "b.malloy"\n' + EXPORT_RAW,
         "m.malloy": 'import "mid.malloy"\n' + MINE,
      },
      "index.malloy": {
         "index.malloy": 'import "b.malloy"\n' + EXPORT_RAW,
         "m.malloy": 'import "index.malloy"\n' + MINE,
      },
      "two files that export it": {
         "mid.malloy": 'import "b.malloy"\n' + EXPORT_RAW,
         "mid2.malloy": 'import "mid.malloy"\n' + EXPORT_RAW,
         "m.malloy": 'import "mid2.malloy"\n' + MINE,
      },
      "a file that exports it under another name": {
         "mid.malloy":
            'import { `r w` is raw } from "b.malloy"\nexport { `r w` }\n',
         "m.malloy": 'import { raw is `r w` } from "mid.malloy"\n' + MINE,
      },
      "the second export of a file": {
         "mid.malloy":
            'import "b.malloy"\n' +
            `source: up is ${TABLE}\nexport { up }\n${EXPORT_RAW}`,
         "m.malloy": 'import "mid.malloy"\n' + MINE,
      },
      "an import after a file that has another one, not exported": {
         "mid.malloy": `source: raw is ${TABLE}\nsource: up is ${TABLE}\nexport { up }\n`,
         "m.malloy": 'import "mid.malloy"\nimport "b.malloy"\n' + MINE,
      },
      "an import before a file that has another one, not exported": {
         "mid.malloy": `source: raw is ${TABLE}\nsource: up is ${TABLE}\nexport { up }\n`,
         "m.malloy": 'import "b.malloy"\nimport "mid.malloy"\n' + MINE,
      },
   };
   for (const [name, files] of Object.entries(EXPORTED)) {
      it(`is the one a direct import gives, through ${name}`, async () => {
         for (const where of ["amount > 0", "amount > 100"]) {
            expect(await kept({ "b.malloy": raw(where), ...files })).toBe(
               await kept({
                  "b.malloy": raw(where),
                  "m.malloy": 'import "b.malloy"\n' + MINE,
               }),
            );
         }
         expect(
            await kept({ "b.malloy": raw("amount > 0"), ...files }),
         ).not.toBe(await kept({ "b.malloy": raw("amount > 100"), ...files }));
      });
   }

   it("is the same however the import is written", async () => {
      const imports = [
         'import ".lib/b.malloy"',
         'import -- why\n ".lib/b.malloy"',
         'import { /* } */ raw } from /* from */ ".lib/b.malloy"',
         "IMPORT {`raw`}FROM '.lib/b.malloy'",
         'import """.lib/b.malloy"""',
      ];
      const addresses: string[] = [];
      for (const written of imports) {
         addresses.push(
            await kept({
               // Listed by no walk of the package: only the import finds it.
               ".lib/b.malloy": raw("amount > 0"),
               "m.malloy": `${written}\n${MINE}`,
            }),
         );
      }
      expect(addresses).toEqual(imports.map(() => addresses[0]));
   });

   it.skipIf(process.platform !== "darwin")(
      "is the same when the import spells an accent the other way",
      async () => {
         const composed = "é.malloy".normalize("NFC");
         const decomposed = composed.normalize("NFD");
         const across = (file: string, written: string, where: string) =>
            kept({
               [file]: raw(where),
               "m.malloy": `import "${written}"\n${MINE}`,
            });
         const plain = await across(composed, composed, "amount > 0");
         expect(await across(composed, decomposed, "amount > 0")).toBe(plain);
         expect(await across(decomposed, composed, "amount > 0")).toBe(plain);
         expect(await across(decomposed, composed, "amount > 9")).not.toBe(
            plain,
         );
      },
   );

   it("is none, and the table is not built, when its text reads a name not found", async () => {
      const pkg = await create({
         "b.malloy": raw("amount > 0"),
         "m.malloy": 'import "b.malloy"\n' + MINE,
      });
      const compiled = await compilePackageBuildPlan({
         ...pkg,
         storedAddressPort: async () => {
            const port = (await pkg.storedAddressPort!())!;
            return {
               ...port,
               texts: {
                  keys: () => port.texts.keys(),
                  get: (key: string) => {
                     const text = port.texts.get(key);
                     return text && { ...text, unresolved: ["raw"] };
                  },
               },
            };
         },
      } as typeof pkg);
      expect(Object.values(compiled.textAddresses ?? {})).toEqual([
         {
            untextable:
               "its text reads raw, which no file it imports was found to export",
         },
      ]);
      expect(compiled.tables).toEqual({});
   });
});
