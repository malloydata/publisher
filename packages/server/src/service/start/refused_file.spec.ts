// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A model file that a held version cannot compile, for a column that its table
 * lacks, stays refused through each bind of the version's stored tables, as does
 * a file that imports it. Once the column is back and the version is captured,
 * both answer, and by the access rule as it stands now.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { withModel } from "../package/load_package";

const FILES = {
   "grants.malloy": `source: grants is warehouse.table('grants')
#(materialize) name="active_grants"
source: active_grants is grants -> {
  where: expires_at > now
  select: doc_id, user_id
}
`,
   "secure.malloy": `##! experimental.givens
import "grants.malloy"
given: USER :: number
#(access_filter) g.user_id = $USER
source: docs is warehouse.table('docs') extend {
  join_one: g is active_grants on g.doc_id = id
  dimension: owner is org
}
`,
   "importer.malloy": `import "secure.malloy"
source: more_docs is docs extend {}
`,
};
const KEY = ["pkg", "1.0.0"] as const;
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };

let stand: HeldServer;
let run: (sql: string) => Promise<unknown>;
beforeEach(async () => {
   stand = await heldServer();
   run = (sql) => stand.server.warehouse.runSQL(sql);
});
afterEach(() => stand.close());

const versions = () => stand.server.environment.getVersionService()!;
const now = async () => (await versions().getLoaded(...KEY))!.loaded;
const ask = async (
   file: string,
   source: string,
   givens: Record<string, number> = { USER: 1 },
) =>
   withModel(await now(), file, (model) =>
      answerTo(model!, `run: ${source} -> { select: id }`, givens),
   );
const both = async () => [
   await ask("secure.malloy", "docs"),
   await ask("importer.malloy", "more_docs"),
];

/** Publishes `files` as a version that an earlier server accepted. */
const publishAccepted = async (files: Record<string, string>) => {
   const source = path.join(stand.directory, "source");
   writePackageFiles(source, files, {
      manifest: { name: "pkg", version: "1.0.0" },
   });
   await versions().publish(
      "pkg",
      (to) => fs.promises.cp(source, to, { recursive: true }),
      { sourceLocation: source, promotion: "on-publish", accepted: true },
   );
};

it("stays refused, with what imports it, until its column is back, and then answers by the grants of now", async () => {
   await run(
      "CREATE TABLE grants AS SELECT * FROM (VALUES (1::BIGINT, 1::BIGINT, TIMESTAMP '2100-01-01'), (2, 1, TIMESTAMP '2100-01-01')) t(doc_id, user_id, expires_at)",
   );
   // The column that `secure.malloy` names is missing.
   await run("CREATE TABLE docs AS SELECT * FROM (VALUES (1), (2)) t(id)");
   await publishAccepted(FILES);
   const REFUSED = { refused: { name: "ModelRefusedError" } };
   expect(await both()).toMatchObject([REFUSED, REFUSED]);

   const { built } = await stand.server.build();
   expect(built).toEqual([expect.stringMatching(/^active_grants /)]);
   // The table that is stored still holds the grant of doc 2.
   await run(
      "UPDATE grants SET expires_at = TIMESTAMP '2001-01-01' WHERE doc_id = 2",
   );
   expect(
      await run("SELECT doc_id FROM active_grants ORDER BY 1"),
   ).toMatchObject({ rows: [{ doc_id: "1" }, { doc_id: "2" }] });
   for (let i = 0; i < 2; i++) {
      await stand.held.rebind(NAME);
      expect(await both()).toMatchObject([REFUSED, REFUSED]);
   }

   await run("ALTER TABLE docs ADD COLUMN org VARCHAR DEFAULT 'a'");
   stand.server.forgetSchemas();
   await stand.held.tryNow(NAME);
   await stand.held.captureWaiting();
   // The rule reads the clock, so no stored table answers for it.
   expect(
      Object.values((await now()).getBuildPlan()!.refusedSources ?? {}).map(
         ({ name, reason }) => [name, reason],
      ),
   ).toEqual([["active_grants", "current_time"]]);
   const ONE = { rows: ['{"id":1}'], servedFrom: null };
   expect(await both()).toMatchObject([ONE, ONE]);
   await stand.held.rebind(NAME);
   expect(await both()).toMatchObject([ONE, ONE]);
}, 90_000);

it("leaves the stored tables of the other files to answer, after each restart too, with no read of what they are over", async () => {
   await run("CREATE TABLE docs AS SELECT 1 AS id");
   await publishAccepted({
      "good.malloy": `source: base is warehouse.table('orders')
#(materialize)
source: kept is base -> { select: id }
#(materialize) freshness.window=1h freshness.fallback=refuse
source: strict is base -> { select: id; order_by: id }`,
      "over.malloy": `import "good.malloy"
source: over is kept extend {}`,
      "broken.malloy":
         "source: x is warehouse.table('docs') extend { dimension: o is org }",
   });
   expect((await stand.server.build()).built).toHaveLength(2);
   const STORED = { servedFrom: "database" };
   const all = async () => [
      await ask("good.malloy", "kept", {}),
      await ask("good.malloy", "strict", {}),
      await ask("over.malloy", "over", {}),
      await ask("broken.malloy", "x", {}),
   ];
   const EXPECTED = [
      STORED,
      STORED,
      STORED,
      { refused: { name: "ModelRefusedError" } },
   ];
   expect(await all()).toMatchObject(EXPECTED);

   // Neither is there to be read again; a stored table is.
   await run("DROP TABLE orders");
   await run("DROP TABLE docs");
   stand.server.forgetSchemas();
   const { warehouse } = stand.server;
   const reads = [
      spyOn(warehouse, "fetchSchemaForTables"),
      spyOn(warehouse, "fetchSchemaForSQLStruct"),
   ];
   const readNow = () => reads.reduce((n, spy) => n + spy.mock.calls.length, 0);
   try {
      for (let restarts = 0; restarts < 2; restarts++) {
         expect(await stand.restart()).toBe(0);
         expect(readNow()).toBe(0);
         expect(await all()).toMatchObject(EXPECTED);
         // The first query asked again, and what it could not read takes nothing away.
         await stand.held.tryNow(NAME);
         expect(readNow()).toBeGreaterThan(0);
         expect(await all()).toMatchObject(EXPECTED);
         for (const spy of reads) spy.mockClear();
      }
      // As after an upgrade, which compiles each version again.
      for (const file of fs.readdirSync(stand.directory)) {
         fs.rmSync(path.join(stand.directory, file), { recursive: true });
      }
      expect(await stand.restart()).toBe(1);
      expect(readNow()).toBe(0);
      expect(await all()).toMatchObject(EXPECTED);
      await stand.held.tryNow(NAME);
      expect(await stand.restart()).toBe(0);
   } finally {
      for (const spy of reads) spy.mockRestore();
   }
}, 90_000);
