// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Each planned table's text address, computed beside its address by a
 * build's plan: from its definition's text and its ancestors' (the extract
 * walk), its connection's stored identity read from the connection as built,
 * its upstream fold and, in a published version, its package files' content.
 */

import { PostgresConnection } from "@malloydata/db-postgres";
import { DuckDBConnection } from "@malloydata/db-duckdb";
import {
   type Connection,
   FixedConnectionMap,
   MalloyConfig,
} from "@malloydata/malloy";
import * as fs from "fs/promises";
import * as path from "path";
import { afterEach, describe, expect, it } from "bun:test";
import {
   DIGEST_IDENTITY_PREFIX,
   UnknownConnectionKeys,
} from "./address/stored_identity";
import { applyConnectionFingerprint } from "./connection";
import { recordConnectionType } from "./connection_type";
import type { BuildPlanPackage } from "./materialization/domain/plan_input";
import { compilePackageBuildPlan } from "./materialization/plan/build_plan_compile";
import { recordedDriverDigest, secretFreeDigest } from "./secret_free_digest";
import {
   connectionStoredIdentity,
   storedAddressPortOf,
} from "./stored_address_port";
import { tempBuildPlanPackages } from "../test_helpers/incremental_test_harness";
import {
   hashPackageTree,
   hashPackageTreeWithFiles,
   type VersionFiles,
} from "./versions/package_content_hash";
import { packageFilesIdentity } from "./extracts/extract_binding";

const packages = tempBuildPlanPackages();
const opened: DuckDBConnection[] = [];
afterEach(async () => {
   for (const c of opened.splice(0)) await c.close().catch(() => {});
   await packages.cleanup();
});

const ROWS = `duckdb.sql("SELECT 1 AS id, 10 AS amount, 'A' AS category")`;

/** A package of `files`, its build plan's port the real one. */
async function packageOf(
   files: Record<string, string>,
   versionId?: string,
   /** The version's kept manifest: `true` reads its tree as a publish does. */
   kept?: VersionFiles | true,
): Promise<BuildPlanPackage> {
   const models = Object.fromEntries(
      Object.entries(files).filter(([f]) => f.endsWith(".malloy")),
   );
   const pkg = await packages.create(models);
   const dir = pkg.getPackagePath();
   for (const [file, text] of Object.entries(files)) {
      if (file.endsWith(".malloy")) continue;
      await fs.mkdir(path.dirname(path.join(dir, file)), { recursive: true });
      await fs.writeFile(path.join(dir, file), text);
   }
   // A sandbox over the package's root, recorded as a package's is.
   const duckdb = recordConnectionType(
      new DuckDBConnection("duckdb", ":memory:", dir),
      "duckdb",
   );
   opened.push(duckdb);
   const malloyConfig = new MalloyConfig({ connections: {} });
   malloyConfig.wrapConnections(
      () => new FixedConnectionMap(new Map([["duckdb", duckdb]]), "duckdb"),
   );
   const unknownKeys = new UnknownConnectionKeys(() => {});
   const manifest =
      kept === true ? (await hashPackageTreeWithFiles(dir)).files : kept;
   return {
      ...pkg,
      getMalloyConfig: () => malloyConfig,
      getMalloyConnection: async () => duckdb,
      getVersionId: () => versionId,
      storedAddressPort: () =>
         storedAddressPortOf({
            packagePath: dir,
            environmentName: "env",
            packageName: "pkg",
            versionId,
            ...(manifest ? { files: manifest } : {}),
            unknownKeys,
         }),
   };
}

/** Each planned table's text address, by the source's name. */
async function textAddresses(
   pkg: BuildPlanPackage,
): Promise<Record<string, string>> {
   const compiled = await compilePackageBuildPlan(pkg);
   const out: Record<string, string> = {};
   for (const [sourceID, address] of Object.entries(
      compiled.textAddresses ?? {},
   )) {
      const name = compiled.tables[sourceID].source.name;
      if (typeof address !== "string") {
         throw new Error(`${name}: ${address.untextable}`);
      }
      out[name] = address;
   }
   return out;
}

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
   it("computes one per planned table, beside its address", async () => {
      const pkg = await packageOf({ "m.malloy": MODEL });
      const compiled = await compilePackageBuildPlan(pkg);
      const ids = Object.keys(compiled.tables);
      expect(ids.length).toBeGreaterThan(0);
      for (const id of ids) {
         const text = compiled.textAddresses?.[id];
         expect(typeof text).toBe("string");
         expect(text as string).toMatch(/^[0-9a-f]{64}$/);
         expect(text).not.toBe(compiled.addresses?.[id]);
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
      expect(await port.packageFiles("duckdb", "../outside.csv")).toEqual([]);
      expect(await port.packageFiles("pg", "data/o.csv")).toEqual([]);
      expect(port.foldVersionId).toBeUndefined();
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
