// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract over BigQuery, after an edit leads its connection to another project: the
 * plan made since spells the table as the version's check says that its name leads to
 * now, so no build of it runs until the project is set back.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import { SourceRefusedError } from "../../errors";
import {
   askedWithoutCredential,
   type BigQueryOverHttp,
   bigQueryOverHttp,
} from "../../test_helpers/bigquery_over_http";
import { type FileLake, fileLake } from "../../test_helpers/extract_lake";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { DUCKLAKE } from "../connections/types/ducklake";
import { setInputCheckModeForTests } from "../inputs/binding_check";
import { inputKey } from "../model/ir/column_reads";
import { withModel } from "../package/load_package";
import type { Package } from "../package/package";

let bigQuery: BigQueryOverHttp;
let lake: FileLake;
let stand: HeldServer;
let restores: (() => void)[];

beforeEach(async () => {
   bigQuery = bigQueryOverHttp(["p-1.d.us.ers", "q-1.d.us.ers"]);
   const host = process.env.BIGQUERY_EMULATOR_HOST;
   process.env.BIGQUERY_EMULATOR_HOST = bigQuery.host;
   lake = await fileLake();
   const attach = spyOn(DUCKLAKE.destination!, "attach").mockImplementation(
      async (session, alias) => {
         await session.runSQL(`ATTACH IF NOT EXISTS ':memory:' AS "${alias}"`);
         await session.runSQL(
            `CREATE SCHEMA IF NOT EXISTS "${alias}".extracts`,
         );
         return true;
      },
   );
   restores = [
      askedWithoutCredential(),
      () => attach.mockRestore(),
      () => {
         if (host === undefined) delete process.env.BIGQUERY_EMULATOR_HOST;
         else process.env.BIGQUERY_EMULATOR_HOST = host;
      },
      () => setInputCheckModeForTests(undefined),
   ];
   stand = await heldServer(undefined, undefined, [
      { ...lake.destination, managed: true } as never,
      bq("p-1"),
   ]);
   await stand.server.environment.update({
      storageDestinations: [
         {
            ...lake.destination,
            ducklakeConnection: {
               ...lake.destination.ducklakeConnection!,
               destinationSchema: "extracts",
            },
         },
      ],
   });
});
afterEach(async () => {
   await stand.close();
   for (const restore of restores) restore();
   lake.restore();
   bigQuery.stop();
});

const bq = (defaultProjectId: string) =>
   ({
      name: "bq",
      type: "bigquery",
      bigqueryConnection: { defaultProjectId },
   }) as never;

const lead = (project: string) => {
   const { environment } = stand.server;
   const others = environment.extractEnvironment().connections!();
   return environment.update({
      connections: [...others.filter(({ name }) => name !== "bq"), bq(project)],
   });
};

const ELSEWHERE = "load-table-resolves-elsewhere";
// Quoted with a dot: an extract has to name its table in three parts, and BigQuery's
// client puts the project before one of two.
const ASKED = "d.`us.ers`";
const MODEL = `source: users is bq.table('${ASKED}')

#(extract) into="lake.users_x"
source: users_x is bq.table('${ASKED}') -> { select: id }
`;
const IN_FULL = `source: in_full is bq.table('q-1.${ASKED}')

#(extract) into="lake.in_full_x"
source: in_full_x is bq.table('q-1.${ASKED}') -> { select: id }
`;
const plannedIn = (pkg: Package, target: string) =>
   pkg.getExtractPlan().find((planned) => planned.target === target)!;
/** Each source as a run compiles it once the connection leads to `q-1`. */
const compiledIn = async (pkg: Package) => {
   const contents = await withModel(
      pkg,
      "m.malloy",
      (model) => model!.getModelDef()!.contents,
   );
   const routed = JSON.parse(
      JSON.stringify(contents).replaceAll(`p-1.${ASKED}`, `q-1.${ASKED}`),
   ) as typeof contents;
   return Object.fromEntries(
      Object.entries(routed).map(([name, query]) => [
         name,
         { query, modelDef: { contents: routed } },
      ]),
   );
};
const codeOf = async (asked: ReturnType<Package["extractBuildRefusal"]>) => {
   const refusal = await asked;
   return refusal instanceof SourceRefusedError
      ? refusal.finding.code
      : refusal;
};

for (const mode of ["enforce", "observe"] as const) {
   it(`is not built from there, under ${mode}`, async () => {
      const pkg = await stand.server.publish({ "m.malloy": MODEL });
      setInputCheckModeForTests(mode);
      const before = plannedIn(pkg, "lake.users_x");
      expect(before.inputs).toEqual([inputKey("bq", `p-1.${ASKED}`)]);
      expect(await codeOf(pkg.extractBuildRefusal(before))).toBeUndefined();

      await lead("q-1");
      await pkg.refreshExtracts();
      const since = plannedIn(pkg, "lake.users_x");
      expect(since.inputs).toEqual([inputKey("bq", `q-1.${ASKED}`)]);
      expect(since.address).not.toBe(before.address);
      expect(await codeOf(pkg.extractBuildRefusal(since))).toBe(ELSEWHERE);

      // What a run compiled itself is judged by what that reads, whatever the plan lists.
      const { users } = await compiledIn(pkg);
      const unlisted = { ...since, inputs: [] };
      expect(await codeOf(pkg.extractBuildRefusal(unlisted, users))).toBe(
         ELSEWHERE,
      );

      await lead("p-1");
      await pkg.refreshExtracts();
      const again = plannedIn(pkg, "lake.users_x");
      expect(again.address).toBe(before.address);
      expect(await codeOf(pkg.extractBuildRefusal(again))).toBeUndefined();
   }, 60_000);

   it(`is built where it names that project itself, under ${mode}`, async () => {
      const pkg = await stand.server.publish({
         "m.malloy": `${MODEL}\n${IN_FULL}`,
      });
      setInputCheckModeForTests(mode);
      await lead("q-1");
      await pkg.refreshExtracts();
      const planned = plannedIn(pkg, "lake.in_full_x");
      const { in_full } = await compiledIn(pkg);
      expect(await codeOf(pkg.extractBuildRefusal(planned))).toBeUndefined();
      expect(
         await codeOf(pkg.extractBuildRefusal(planned, in_full)),
      ).toBeUndefined();
   }, 60_000);
}
