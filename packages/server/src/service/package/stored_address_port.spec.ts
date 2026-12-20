// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Each planned table's text address, computed beside its address by a
 * build's plan: from its definition's text and its ancestors' (the extract
 * walk), its connection's stored identity read from the connection as built,
 * its upstream fold and, in a published version, its package files' content.
 */

import { PostgresConnection } from "@malloydata/db-postgres";
import type { Connection } from "@malloydata/malloy";
import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import {
   DIGEST_IDENTITY_PREFIX,
   UnknownConnectionKeys,
} from "../address/stored_identity";
import { applyConnectionFingerprint } from "../connections/connection";
import { compilePackageBuildPlan } from "../materialization/plan/build_plan_compile";
import {
   recordedDriverDigest,
   secretFreeDigest,
} from "../connections/secret_free_digest";
import {
   connectionStoredIdentity,
   storedAddressPortOf,
} from "./stored_address_port";
import {
   ROWS,
   textAddressesOf,
   textAddressPackages,
} from "../../test_helpers/text_address_packages";
import {
   hashPackageTree,
   hashPackageTreeWithFiles,
   type VersionFiles,
} from "../versions/package_content_hash";
import { packageFilesIdentity } from "../extracts/extract_binding";

/** Whether the temporary directory's file system folds case, as macOS's does by default. */
function caseInsensitive(): boolean {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "case-"));
   try {
      fs.writeFileSync(path.join(dir, "a"), "");
      return fs.existsSync(path.join(dir, "A"));
   } finally {
      fs.rmSync(dir, { recursive: true, force: true });
   }
}

const packages = textAddressPackages();
afterEach(async () => {
   await packages.cleanup();
});

const packageOf = packages.create;
const textAddresses = textAddressesOf;

const MODEL = `
source: base is ${ROWS} extend {
  dimension: doubled is amount * 2
}

#(materialize)
source: stored is base extend {
  measure: total is amount.sum()
}
`;

describe("a build's plan computes each table's text address", () => {
   it("computes one per planned table, and it is the table's address", async () => {
      const pkg = await packageOf({ "m.malloy": MODEL });
      const compiled = await compilePackageBuildPlan(pkg);
      const ids = Object.keys(compiled.tables);
      expect(ids.length).toBeGreaterThan(0);
      for (const id of ids) {
         const text = compiled.textAddresses?.[id];
         expect(typeof text).toBe("string");
         expect(text as string).toMatch(/^[0-9a-f]{64}$/);
         expect(compiled.addresses?.[id]).toBe(text as string);
      }
   });

   it("is unchanged by a comment or a note that defines no content", async () => {
      const before = await textAddresses(
         await packageOf({ "m.malloy": MODEL }),
      );
      const after = await textAddresses(
         await packageOf({
            "m.malloy": `// a comment\n${MODEL.replace(
               "#(materialize)",
               '#(materialize) freshness.window="1h"\n#(doc) "stored"',
            )}`,
         }),
      );
      expect(after).toEqual(before);
   });

   it("moves with the declaration, an ancestor or an imported file", async () => {
      const before = await textAddresses(
         await packageOf({ "m.malloy": MODEL }),
      );
      const declaration = await textAddresses(
         await packageOf({
            "m.malloy": MODEL.replace("amount.sum()", "amount.max()"),
         }),
      );
      const ancestor = await textAddresses(
         await packageOf({
            "m.malloy": MODEL.replace("amount * 2", "amount * 3"),
         }),
      );
      const imported = (body: string) =>
         packageOf({
            "base.malloy": `source: base is ${ROWS} extend { dimension: doubled is ${body} }`,
            "m.malloy": `import "base.malloy"\n#(materialize)\nsource: stored is base extend { measure: total is amount.sum() }`,
         });
      const one = await textAddresses(await imported("amount * 2"));
      const two = await textAddresses(await imported("amount * 3"));
      expect(declaration.stored).not.toBe(before.stored);
      expect(ancestor.stored).not.toBe(before.stored);
      expect(two.stored).not.toBe(one.stored);
   });

   describe("hashes the given a source reads, through selective imports", () => {
      const b = (k: string) =>
         `##! experimental.givens\ngiven: K :: number is ${k}`;
      const C = `##! experimental.givens\ngiven: K :: number is 99\nsource: x is ${ROWS}`;
      const both = async (
         model: string,
         files: Record<string, string> = {},
      ): Promise<{ text: [string, string]; today: [string, string] }> => {
         const at = (k: string) =>
            packageOf({
               "b.malloy": b(k),
               "c.malloy": C,
               ...files,
               "m.malloy": model,
            });
         const one = await at("2");
         const two = await at("3");
         const address = async (pkg: typeof one) => {
            const compiled = await compilePackageBuildPlan(pkg);
            const id = Object.keys(compiled.tables).find(
               (k) => compiled.tables[k].source.name === "stored",
            ) as string;
            return [
               compiled.textAddresses?.[id] as string,
               compiled.addresses?.[id] as string,
            ];
         };
         const [t1, a1] = await address(one);
         const [t2, a2] = await address(two);
         return { text: [t1, t2], today: [a1, a2] };
      };

      it("past a file whose unselected given shares its name", async () => {
         const moved = await both(
            `##! experimental.givens\nimport { x } from "c.malloy"\nimport { K } from "b.malloy"\n#(materialize)\nsource: stored is ${ROWS} -> { group_by: k is amount * $K }`,
         );
         // What the build computes moves, and so must the text address.
         expect(moved.today[1]).not.toBe(moved.today[0]);
         expect(moved.text[1]).not.toBe(moved.text[0]);
      });

      it("under a rename", async () => {
         const moved = await both(
            `##! experimental.givens\nimport { J is K } from "b.malloy"\n#(materialize)\nsource: stored is ${ROWS} -> { group_by: k is amount * $J }`,
         );
         expect(moved.today[1]).not.toBe(moved.today[0]);
         expect(moved.text[1]).not.toBe(moved.text[0]);
      });

      it("read by an ancestor in another file", async () => {
         const moved = await both(
            `##! experimental.givens\nimport { src } from "a.malloy"\n#(materialize)\nsource: stored is src -> { group_by: k }`,
            {
               "a.malloy": `##! experimental.givens\nimport "b.malloy"\nsource: src is ${ROWS} extend { dimension: k is amount * $K }`,
            },
         );
         expect(moved.today[1]).not.toBe(moved.today[0]);
         expect(moved.text[1]).not.toBe(moved.text[0]);
      });
   });

   it("follows an input written in place to the source it refines", async () => {
      const model = (parent: string) => `
#(materialize)
source: pa is ${ROWS} extend { dimension: tag is ${parent} }

#(materialize)
source: pq is pa extend { dimension: x is 1 } -> { group_by: tag, x }
`;
      const one = await textAddresses(
         await packageOf({ "m.malloy": model("'a'") }),
      );
      const two = await textAddresses(
         await packageOf({ "m.malloy": model("'b'") }),
      );
      expect(two.pa).not.toBe(one.pa);
      expect(two.pq).not.toBe(one.pq);
      // The compiled query's input, written in place, is followed to pa.
      const compiled = await compilePackageBuildPlan(
         await packageOf({ "m.malloy": model("'a'") }),
      );
      const pq = Object.keys(compiled.tables).find(
         (id) => compiled.tables[id].source.name === "pq",
      ) as string;
      expect(compiled.addressReads?.[pq]?.input).toBe("pa");
   });

   it("gives none to a virtual() source, which cannot be keyed", async () => {
      const compiled = await compilePackageBuildPlan(
         await packageOf({
            "m.malloy": `##! experimental.virtual_source\n#(materialize)\nsource: stored is duckdb.virtual('v1') extend { dimension: x is 1 }`,
         }),
      );
      const [id] = Object.keys(compiled.tables);
      // As its stored address is refused.
      expect(compiled.addresses?.[id]).toEqual({
         unaddressable: expect.stringContaining("cannot be keyed"),
      });
      expect(compiled.textAddresses?.[id]).toEqual({
         untextable:
            "it reads virtual() source v1 on connection duckdb, which cannot be keyed",
      });
   });

   it("hashes a rollup's grain however it is spelled", async () => {
      const model = (rollup: string) => `
source: orders is ${ROWS} extend {
  ${rollup}
  measure: total is amount.sum()
}
`;
      const spelled = await textAddresses(
         await packageOf({ "m.malloy": model('#(rollup) grain=["category"]') }),
      );
      const respelled = await textAddresses(
         await packageOf({
            "m.malloy": model("#(rollup)   grain = [ category ]"),
         }),
      );
      const regrained = await textAddresses(
         await packageOf({ "m.malloy": model('#(rollup) grain=["id"]') }),
      );
      expect(Object.values(respelled)).toEqual(Object.values(spelled));
      expect(Object.values(regrained)).not.toEqual(Object.values(spelled));
   });
});

describe("a #(materialize) annotation's content keys", () => {
   const DIM = `duckdb.sql("SELECT 'A' AS category, 5 AS amount")`;
   const ITEMS = `duckdb.sql("SELECT 1 AS order_id, 'x' AS sku UNION ALL SELECT 1, 'y'")`;
   const TAGS = `duckdb.sql("SELECT 1 AS order_id, 't' AS tag")`;
   const model = (note: string) => `
source: dim is ${DIM} extend { primary_key: category }
source: items is ${ITEMS} extend { primary_key: sku }
source: tags is ${TAGS} extend { primary_key: tag }
${note}
source: stored is ${ROWS} extend {
  primary_key: id
  join_one: dim on category = dim.category
  join_many: items on id = items.order_id
  join_many: tags on id = tags.order_id
}
`;
   const stored = async (note: string) =>
      (await textAddresses(await packageOf({ "m.malloy": model(note) })))
         .stored;

   it("moves when inline= stores a join_one's columns", async () => {
      expect(await stored('#(materialize) inline=["dim"]')).not.toBe(
         await stored("#(materialize)"),
      );
   });

   it("moves when inline= makes it a pair table", async () => {
      expect(await stored('#(materialize) inline=["items"]')).not.toBe(
         await stored("#(materialize)"),
      );
   });

   it("hashes inline= parsed: respelled or reordered, it moves nothing", async () => {
      const spelled = await stored('#(materialize) inline=["dim", "items"]');
      expect(await stored("#(materialize)  inline = [ items, dim, dim ]")).toBe(
         spelled,
      );
   });

   it("moves when the order of a pair table's paths, which sets its blocks, changes", async () => {
      expect(await stored('#(materialize) inline=["tags", "items"]')).not.toBe(
         await stored('#(materialize) inline=["items", "tags"]'),
      );
   });

   it("moves nothing for a key that defines no content", async () => {
      const plain = await stored('#(materialize) inline=["dim"]');
      expect(
         await stored('#(materialize) inline=["dim"] freshness.window="1h"'),
      ).toBe(plain);
   });
});

describe("a published version's package files", () => {
   const model = (read: string) => `
#(materialize)
source: orders is duckdb.table('${read}') extend { measure: n is count() }
`;

   /** A published version's text address, its manifest read as a publish reads it. */
   async function version(
      files: Record<string, string>,
      read = "data/o.csv",
      kept: VersionFiles | true | null = true,
   ): Promise<string> {
      const pkg = await packageOf(
         { "m.malloy": model(read), ...files },
         "1.0.0",
         kept ?? undefined,
      );
      return (await textAddresses(pkg)).orders;
   }

   it("shares an address between versions whose files are equal", async () => {
      expect(await version({ "data/o.csv": "id\n1\n" })).toBe(
         await version({ "data/o.csv": "id\n1\n" }),
      );
   });

   it("moves when a file's content changes", async () => {
      expect(await version({ "data/o.csv": "id\n2\n" })).not.toBe(
         await version({ "data/o.csv": "id\n1\n" }),
      );
   });

   it("moves when any file a glob read covers changes", async () => {
      for (const read of ["data/*.csv", "data/**/*.csv"]) {
         const one = await version(
            { "data/a.csv": "id\n1\n", "data/b.csv": "id\n1\n" },
            read,
         );
         const two = await version(
            { "data/a.csv": "id\n1\n", "data/b.csv": "id\n2\n" },
            read,
         );
         expect(two).not.toBe(one);
      }
   });

   it("folds the version id past the caps, or with no manifest kept", async () => {
      const files = { "data/o.csv": "id\n1\n" };
      const hashed = await version(files);
      const overCaps = await version(files, "data/o.csv", {
         files: new Map(),
         refused: new Map(),
         overCaps: true,
      });
      const none = await version(files, "data/o.csv", null);
      expect(overCaps).not.toBe(hashed);
      expect(none).toBe(overCaps);
      // The version id stands for its files: a changed file moves nothing.
      expect(
         await version({ "data/o.csv": "id\n2\n" }, "data/o.csv", null),
      ).toBe(none);
   });

   it("names a refused file by path, without folding the version id", async () => {
      const pkg = await packageOf(
         { "m.malloy": model("data/*.csv"), "data/a.csv": "id\n1\n" },
         "1.0.0",
         {
            files: new Map([["data/a.csv", { size: 5, sha256: "aa" }]]),
            refused: new Map([["data/link.csv", "leads out of the package"]]),
         },
      );
      const port = await (
         pkg.storedAddressPort as () => ReturnType<typeof storedAddressPortOf>
      )();
      expect(port.foldVersionId).toBeUndefined();
      expect(await port.packageFiles("duckdb", "'data/*.csv'")).toEqual([
         { path: "data/a.csv", size: 5, sha256: "aa" },
         { path: "data/link.csv", refused: true },
      ]);
   });

   it("folds the version id for a read no file of the manifest matches", async () => {
      const pkg = await packageOf(
         { "m.malloy": model("data/o.csv"), "data/o.csv": "id\n1\n" },
         "1.0.0",
         true,
      );
      const port = await (
         pkg.storedAddressPort as () => ReturnType<typeof storedAddressPortOf>
      )();
      // A case-insensitive file system reads data/o.csv for it.
      expect(await port.packageFiles("duckdb", "'DATA/O.CSV'")).toEqual([
         { path: "DATA/O.CSV", versionId: "1.0.0" },
      ]);
   });

   it.if(caseInsensitive())(
      "moves with a file a case-folded read reads",
      async () => {
         const read = (csv: string, versionId: string) =>
            packageOf(
               { "m.malloy": model("DATA/O.CSV"), "data/o.csv": csv },
               versionId,
               true,
            ).then(textAddresses);
         expect((await read("id\n2\n", "2.0.0")).orders).not.toBe(
            (await read("id\n1\n", "1.0.0")).orders,
         );
      },
   );

   it("names a file by path in a package that is not a published version", async () => {
      const pkg = await packageOf({
         "m.malloy": model("data/o.csv"),
         "data/o.csv": "id\n1\n",
      });
      const port = await storedAddressPortOf({
         packagePath: pkg.getPackagePath(),
         environmentName: "env",
         packageName: "pkg",
         versionId: undefined,
         unknownKeys: new UnknownConnectionKeys(() => {}),
      });
      expect(await port.packageFiles("duckdb", "'data/o.csv'")).toEqual([
         { path: "data/o.csv" },
      ]);
      expect(
         await port.packageFiles("duckdb", "['data/a.csv', 'data/b.csv']"),
      ).toEqual([{ path: "data/a.csv" }, { path: "data/b.csv" }]);
      expect(await port.packageFiles("duckdb", "'data/it''s.csv'")).toEqual([
         { path: "data/it's.csv" },
      ]);
      expect(
         await port.packageFiles(
            "duckdb",
            `['data/it''s.csv', "data/""q"".csv"]`,
         ),
      ).toEqual([{ path: "data/it's.csv" }, { path: 'data/"q".csv' }]);
      expect(await port.packageFiles("duckdb", "../outside.csv")).toEqual([]);
      expect(await port.packageFiles("pg", "data/o.csv")).toEqual([]);
      expect(port.foldVersionId).toBeUndefined();
   });
});

describe("a read on the sandbox that is not a table read", () => {
   // Its SQL may name any file of the package, so a published version folds
   // every file of its manifest, or its id where that stands for them.
   const READS: Record<string, string> = {
      ".sql()": `#(materialize)\nsource: stored is duckdb.sql("""SELECT * FROM 'data/o.csv'""") -> { group_by: id }`,
      "read_csv() in .sql()": `#(materialize)\nsource: stored is duckdb.sql("""SELECT * FROM read_csv('data/o.csv')""") -> { group_by: id }`,
      "an ancestor's .sql()": `source: o is duckdb.sql("""SELECT * FROM 'data/o.csv'""")\n#(materialize)\nsource: stored is o -> { group_by: id }`,
   };

   const stored = async (
      model: string,
      csv: string,
      versionId?: string,
      kept?: true,
   ) =>
      (
         await textAddresses(
            await packageOf(
               { "m.malloy": model, "data/o.csv": csv },
               versionId,
               kept,
            ),
         )
      ).stored;

   it.each(Object.entries(READS))(
      "%s: moves when a file of the version changes",
      async (_, model) => {
         expect(await stored(model, "id\n2\n", "2.0.0", true)).not.toBe(
            await stored(model, "id\n1\n", "1.0.0", true),
         );
         // Versions whose files are equal share it.
         expect(await stored(model, "id\n1\n", "2.0.0", true)).toBe(
            await stored(model, "id\n1\n", "1.0.0", true),
         );
      },
   );

   it.each(Object.entries(READS))(
      "%s: folds the version id with no manifest kept",
      async (_, model) => {
         expect(await stored(model, "id\n2\n", "2.0.0")).not.toBe(
            await stored(model, "id\n1\n", "1.0.0"),
         );
      },
   );

   it("folds nothing outside a published version: its SQL names the path", async () => {
      const model = READS[".sql()"];
      expect(await stored(model, "id\n2\n")).toBe(
         await stored(model, "id\n1\n"),
      );
   });
});

describe("a version's file manifest", () => {
   it("is read in the content hash's pass, which keeps its value", async () => {
      const pkg = await packageOf({
         "m.malloy": "source: x is duckdb.sql('select 1')",
         "data/o.csv": "id\n1\n",
         "data/deep/p.csv": "a\n",
      });
      const dir = pkg.getPackagePath();
      const both = await hashPackageTreeWithFiles(dir);
      expect(both.contentHash).toBe(await hashPackageTree(dir));
   });

   it("names each plain file exactly as an extract names it", async () => {
      const pkg = await packageOf({
         "m.malloy": "source: x is duckdb.sql('select 1')",
         "data/o.csv": "id\n1\n",
         "data/deep/p.csv": "a\n",
         ".hidden": "skipped",
      });
      const dir = pkg.getPackagePath();
      const { files } = await hashPackageTreeWithFiles(dir);
      const extract = await packageFilesIdentity(dir, "**");
      expect("identity" in extract).toBe(true);
      expect(
         JSON.stringify(
            [...files.files].map(([f, { size, sha256 }]) => [f, size, sha256]),
         ),
      ).toBe((extract as { identity: string }).identity);
   });
});

describe("the stored identity reads the driver's digest, never the fingerprint", () => {
   const SECRET = "S3CRET-sentinel";
   const build = () =>
      new PostgresConnection({
         name: "pg",
         connectionString: `postgres://u:${SECRET}@db/sales`,
      });
   const metadata = (fingerprint: string) =>
      ({
         apiConnection: { name: "pg", type: "postgres", fingerprint },
      }) as Parameters<typeof applyConnectionFingerprint>[1];

   it("records the driver's digest before the fingerprint replaces getDigest", () => {
      const connection = build();
      const driver = secretFreeDigest(build()) as string;
      applyConnectionFingerprint(connection, metadata("host-fingerprint"));
      expect(connection.getDigest()).toBe("host-fingerprint");
      expect(recordedDriverDigest(connection)).toBe(driver);
      expect(recordedDriverDigest(connection)).not.toBe("host-fingerprint");
      // A second pass, after the override, keeps the first reading.
      applyConnectionFingerprint(connection, metadata("host-fingerprint"));
      expect(recordedDriverDigest(connection)).toBe(driver);
   });

   it("gives a connection with no identity of its own the driver's digest", () => {
      const connection = build();
      const driver = secretFreeDigest(build()) as string;
      applyConnectionFingerprint(connection, metadata("host-fingerprint"));
      const identity = connectionStoredIdentity(
         "pg",
         connection as Connection,
         new UnknownConnectionKeys(() => {}),
      );
      expect(identity).toBe(`${DIGEST_IDENTITY_PREFIX}${driver}`);
      expect(identity).not.toContain("host-fingerprint");
      expect(identity).not.toContain(SECRET);
   });
});
