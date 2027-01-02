// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An extract over BigQuery, after an edit leads its connection to another project: a plan
 * made since reads the table that the version's contract holds, so no build of it runs
 * until the project is set back, and one that names the new table itself is built.
 */

import { afterEach, beforeEach, expect, it, spyOn } from "bun:test";
import { InputCheckPendingError, SourceRefusedError } from "../../errors";
import {
   askedWithoutCredential,
   type BigQueryOverHttp,
   bigQueryOverHttp,
} from "../../test_helpers/bigquery_over_http";
import { type FileLake, fileLake } from "../../test_helpers/extract_lake";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { pollUntil } from "../../test_helpers/poll";
import { DUCKLAKE } from "../connections/types/ducklake";
import { setInputCheckModeForTests } from "../inputs/binding_check";
import { inputKey } from "../model/ir/column_reads";
import type { Package } from "../package/package";

let bigQuery: BigQueryOverHttp;
let lake: FileLake;
let stand: HeldServer;
let restores: (() => void)[];

beforeEach(async () => {
   bigQuery = bigQueryOverHttp([
      "p-1.d.us.ers",
      "q-1.d.us.ers",
      "p-1.d.oth.ers",
   ]);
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

const bq = (defaultProjectId: string | undefined) =>
   ({
      name: "bq",
      type: "bigquery",
      bigqueryConnection: { defaultProjectId },
   }) as never;

const lead = (project: string | undefined) => {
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

it("is planned for the project of now, at another address, where the environment follows", async () => {
   const planned = async () => {
      const { loaded } = (await stand.server.environment
         .getVersionService()!
         .getLoaded("pkg", "1.0.0"))!;
      return [loaded, plannedIn(loaded, "lake.users_x")] as const;
   };
   await stand.server.publish({ "m.malloy": MODEL });
   await stand.restart();
   stand.server.environment.setTableMoves("follow");
   const [, before] = await planned();
   expect(before.inputs).toEqual([inputKey("bq", `p-1.${ASKED}`)]);

   await lead("q-1");
   await pollUntil(
      async () =>
         (await planned())[1]?.inputs?.[0] === inputKey("bq", `q-1.${ASKED}`),
      20_000,
   );
   const [pkg, now] = await planned();
   expect(now.inputs).toEqual([inputKey("bq", `q-1.${ASKED}`)]);
   expect(now.sourceEntityId).not.toBe(before.sourceEntityId);
   // This BigQuery tells no column types, and nothing vouches for the new table before.
   expect(await codeOf(pkg.extractBuildRefusal(now))).toBeInstanceOf(
      InputCheckPendingError,
   );
}, 60_000);

it.each(["refuse", "follow"] as const)(
   "under %s, one beside a name that is held under two projects is planned while the connection names none",
   async (moves) => {
      const STORED = ["env-1", "pkg", "1.0.0"] as const;
      const { server } = stand;
      await server.publish({
         "m.malloy": `source: users is bq.table('${ASKED}')
#(extract) into="lake.items_x"
source: items_x is duckdb.table('items.csv') -> { select: id }
`,
         "items.csv": "id\n1\n",
      });
      const { connections: _, ...contract } = await server.contract();
      const [version] = await server.environment.atStart().versions();
      await server.store.deleteVersionContract(...STORED);
      await server.store.putCapturedVersionContract(...STORED, {
         contentHash: version!.contentHash,
         contract: JSON.stringify({
            ...contract,
            capturedBy: { publisher: "0.33.0" },
            inputs: contract.inputs.flatMap((input) => {
               if (input.handle !== `p-1.${ASKED}`) return input;
               const handle = `q-1.${ASKED}`;
               const schema = {
                  ...(input.schema as object),
                  tablePath: handle,
               };
               return [input, { ...input, handle, schema }];
            }),
         }),
      });
      await stand.restart();
      server.environment.setTableMoves(moves);
      const targets = async () => {
         const { loaded } = (await server.environment
            .getVersionService()!
            .getLoaded("pkg", "1.0.0"))!;
         await loaded.refreshExtracts();
         return loaded.getExtractPlan().map(({ target }) => target);
      };
      for (const project of [undefined, "q-1"]) {
         await lead(project);
         expect(await targets()).toEqual(["lake.items_x"]);
      }
   },
   60_000,
);
