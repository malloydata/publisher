// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract over BigQuery, after an edit leads its connection to another project: a plan
 * made since reads the table that the version's contract holds, so no build of it runs
 * until the project is set back, and one that names the new table itself is built.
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
import type { Package } from "../package/package";

let bigQuery: BigQueryOverHttp;
let lake: FileLake;
let stand: HeldServer;
let restores: (() => void)[];

beforeEach(async () => {
   bigQuery = bigQueryOverHttp(["p-1.d.us.ers", "q-1.d.us.ers"]);
   restores = [
      askedWithoutCredential(bigQuery.host),
      () => setInputCheckModeForTests(undefined),
   ];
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
   restores.push(() => attach.mockRestore());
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
   for (const restore of restores) restore();
   await stand?.close();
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
const MODEL = `#(extract) into="lake.users_x"
source: users_x is bq.table('${ASKED}') -> { select: id }
`;
const IN_FULL = `#(extract) into="lake.in_full_x"
source: in_full_x is bq.table('q-1.${ASKED}') -> { select: id }
`;
const plannedIn = (pkg: Package, target: string) =>
   pkg.getExtractPlan().find((planned) => planned.target === target)!;
const codeOf = async (asked: ReturnType<Package["extractBuildRefusal"]>) => {
   const refusal = await asked;
   return refusal instanceof SourceRefusedError
      ? refusal.finding.code
      : refusal;
};

for (const mode of ["enforce", "observe"] as const) {
   it(`is built only where it names that project itself, under ${mode}`, async () => {
      const pkg = await stand.server.publish({
         "m.malloy": `${MODEL}\n${IN_FULL}`,
      });
      setInputCheckModeForTests(mode);
      const refusals = async () => {
         const users = plannedIn(pkg, "lake.users_x");
         const inFull = plannedIn(pkg, "lake.in_full_x");
         expect(users.inputs).toEqual([inputKey("bq", `p-1.${ASKED}`)]);
         expect(inFull.inputs).toEqual([inputKey("bq", `q-1.${ASKED}`)]);
         return [
            await codeOf(pkg.extractBuildRefusal(users)),
            await codeOf(pkg.extractBuildRefusal(inFull)),
         ];
      };
      expect(await refusals()).toEqual([undefined, undefined]);

      await lead("q-1");
      expect(await refusals()).toEqual([ELSEWHERE, undefined]);
      await pkg.refreshExtracts();
      expect(await refusals()).toEqual([ELSEWHERE, undefined]);

      await lead("p-1");
      await pkg.refreshExtracts();
      expect(await refusals()).toEqual([undefined, undefined]);
   }, 60_000);
}
