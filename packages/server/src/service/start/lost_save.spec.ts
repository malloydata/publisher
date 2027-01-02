// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A save is lost, and what the version is made from gives another key now: it has another
 * contract, which holds the table in the other project, as the connection reads it since.
 * The version is made again once, and from then on it is found under its new key.
 */

import { afterEach, beforeEach, describe, expect, it, spyOn } from "bun:test";
import { ServiceUnavailableError } from "../../errors";
import * as fs from "fs";
import * as path from "path";
import { answerTo } from "../../test_helpers/every_query";
import { pollUntil } from "../../test_helpers/poll";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import type { StartingEnvironment } from "../environment/environment";
import type { BindFrom } from "../materialization/bind_version";
import { NotMadeError } from "../compile/saves/kept_versions";
import { SaveStore } from "../compile/saves/save_store";
import type { VersionContract } from "../inputs/contract";
import { withModel } from "../package/load_package";

const FILES = { "users.malloy": "source: users is warehouse.table('d.users')" };
const STORED = ["env-1", "pkg", "1.0.0"] as const;

let stand: HeldServer;
/** The project that the connection is configured for. */
let project: string;
let isStoreDown: boolean;
beforeEach(async () => {
   project = "p";
   isStoreDown = false;
   stand = await heldServer(
      undefined,
      () => ({
         ...told(project),
         ...(isStoreDown && {
            versions: async () => {
               throw new Error("The store does not answer.");
            },
         }),
      }),
      undefined,
      { isNameUnchecked: true },
   );
});
afterEach(() => stand.close());

const told = (defaultProjectId: string): Partial<StartingEnvironment> => ({
   connections: () =>
      [
         {
            name: "warehouse",
            type: "bigquery",
            bigqueryConnection: { defaultProjectId },
         },
      ] as ReturnType<StartingEnvironment["connections"]>,
});

/** `p` has the table of two rows, and `q` one of a row. */
async function seedProjects({ server: { warehouse } }: HeldServer) {
   for (const sql of [
      "CREATE SCHEMA d",
      "CREATE TABLE d.users AS SELECT * FROM range(2) t(id)",
      ...["p", "q"].flatMap((name, i) => [
         `ATTACH ':memory:' AS ${name}`,
         `CREATE SCHEMA ${name}.d`,
         `CREATE TABLE ${name}.d.users AS SELECT * FROM range(${2 - i}) t(id)`,
      ]),
   ]) {
      await warehouse.runSQL(sql);
   }
}

/** `contract`, of the one table that was read, with that table under each of `projects`. */
function under<C extends Pick<VersionContract, "inputs">>(
   projects: readonly string[],
   contract: C,
): C {
   const [users] = contract.inputs;
   const at = (name: string) => {
      const handle = `${name}.d.users`;
      const schema = { ...(users!.schema as object), tablePath: handle };
      return { ...users!, handle, schema };
   };
   return { ...contract, inputs: projects.map(at) };
}

async function publish(to: HeldServer, projects = ["p"]) {
   await seedProjects(to);
   await to.server.publish(FILES);
   await holdUnder(projects, to);
}

/** Gives the version another contract, which holds the table under `projects`. */
async function holdUnder(projects: readonly string[], { server }: HeldServer) {
   const contract = await server.contract();
   const { contentHash } = (await rowOf(server))!;
   await server.store.deleteVersionContract(...STORED);
   await server.store.putCapturedVersionContract(...STORED, {
      contentHash,
      contract: JSON.stringify(under(projects, contract)),
   });
}

/** With a file whose SQL text is refused, so that the contract is whole in part. */
async function publishInPart(to: HeldServer) {
   await seedProjects(to);
   const { server, directory } = to;
   const source = path.join(directory, "source");
   writePackageFiles(
      source,
      {
         ...FILES,
         "bad.malloy": `source: bad is warehouse.sql("SELECT * FROM gone")`,
      },
      { manifest: { name: "pkg", version: "1.0.0" } },
   );
   await server.environment
      .getVersionService()!
      .publish(
         "pkg",
         (staged) => fs.promises.cp(source, staged, { recursive: true }),
         { sourceLocation: source, promotion: "on-publish", accepted: true },
      );
   await holdPartUnder("p", to);
}

async function holdPartUnder(at: string, { server }: HeldServer) {
   const { store } = server;
   const requests = JSON.parse((await store.getCaptureRequests!(...STORED))!);
   requests.part.contract = under([at], requests.part.contract);
   const { contentHash } = (await rowOf(server))!;
   expect(
      await store.putCaptureRequests!(
         ...STORED,
         contentHash!,
         JSON.stringify(requests),
      ),
   ).toBe(true);
}

const rowOf = async ({ environment }: HeldServer["server"]) =>
   (await environment.atStart().versions())[0];

const held = ({ held }: HeldServer) => {
   const [version] = held.all();
   if (version?.state !== "loaded") throw new Error(JSON.stringify(version));
   const { key, version: file } = version.record.current.compiled!;
   const { key: save } = file.files.find(
      (each) => each.path === "users.malloy",
   )!;
   return { key, save };
};
const rows = async ({ server }: HeldServer) => {
   const { loaded } = (await server.environment
      .getVersionService()!
      .getLoaded("pkg", "1.0.0"))!;
   return withModel(loaded, "users.malloy", (model) =>
      answerTo(model!, "run: users -> { aggregate: n is count() }", {}),
   );
};
const lose = ({ directory }: HeldServer, key: string) =>
   new SaveStore(directory).delete(key);
const hasSave = async ({ directory }: HeldServer, key: string) =>
   (await new SaveStore(directory).get(key)).found;

it("makes a lost save again under its key, where the contract holds the table under two projects", async () => {
   await publish(stand, ["p", "q"]);
   await stand.restart();
   const before = held(stand);

   project = "q";
   await lose(stand, before.save);
   expect(await stand.restart()).toBe(1);
   expect(held(stand)).toEqual(before);
   expect(await hasSave(stand, before.save)).toBe(true);
   // At the place that was recorded (that the name leads elsewhere is not asked here).
   expect(await rows(stand)).toMatchObject({ rows: ['{"n":2}'] });
}, 60_000);

describe("a lost save that gets another key", () => {
   it("is made once by a start, and found by the next ones", async () => {
      await publish(stand);
      expect(await stand.restart()).toBe(1);
      expect(await stand.restart()).toBe(0);
      expect(await rows(stand)).toMatchObject({ rows: ['{"n":2}'] });
      const before = held(stand);

      project = "q";
      await holdUnder(["q"], stand);
      await lose(stand, before.save);
      expect(await stand.restart()).toBe(1);
      const after = held(stand);
      expect(after.key).not.toBe(before.key);
      expect(await rows(stand)).toMatchObject({ rows: ['{"n":1}'] });
      expect(await hasSave(stand, before.save)).toBe(false);

      expect([await stand.restart(), await stand.restart()]).toEqual([0, 0]);
      expect(held(stand)).toEqual(after);
   });

   it("is made once also where the contract is whole in part", async () => {
      await publishInPart(stand);
      await stand.restart();
      expect(await stand.restart()).toBe(0);
      const before = held(stand);

      project = "q";
      await holdPartUnder("q", stand);
      await lose(stand, before.save);
      expect(await stand.restart()).toBe(1);
      const after = held(stand);
      expect(after.key).not.toBe(before.key);

      expect([await stand.restart(), await stand.restart()]).toEqual([0, 0]);
      expect(held(stand)).toEqual(after);

      // Its first query has all that it reads captured again, for the text is refused
      // still. The next start makes the version from that: here the table has the one name
      // that the stand's database gives it, so another key, and the same at each start.
      const part = () => stand.server.store.getCaptureRequests!(...STORED);
      const heldPart = await part();
      expect(await rows(stand)).toMatchObject({ rows: ['{"n":1}'] });
      await pollUntil(async () => (await part()) !== heldPart, 20_000);
      await stand.restart();
      const captured = held(stand);
      expect(captured.key).not.toBe(after.key);
      expect([await stand.restart(), await stand.restart()]).toEqual([0, 0]);
      expect(held(stand)).toEqual(captured);
   }, 60_000);

   it("is not made under the old key by a query, which is told to try again until the version is loaded anew", async () => {
      await publish(stand);
      await stand.restart();
      const before = held(stand);
      project = "q";
      await holdUnder(["q"], stand);
      await lose(stand, before.save);

      const asked = [rows(stand), rows(stand)];
      for (const told of await Promise.all(
         asked.map((answer) => answer.catch((error: unknown) => error)),
      )) {
         expect(told).toBeInstanceOf(ServiceUnavailableError);
         expect(String(told)).toContain("Try again.");
      }
      await pollUntil(async () => held(stand).key !== before.key, 20_000);
      expect(await rows(stand)).toMatchObject({ rows: ['{"n":1}'] });
      expect(await hasSave(stand, before.save)).toBe(false);
      expect(await stand.restart()).toBe(0);
      expect(await rows(stand)).toMatchObject({ rows: ['{"n":1}'] });

      // A server that has the old project, over the same saves.
      const other = await heldServer(undefined, () => told("p"), undefined, {
         sharedDirectory: stand.directory,
         isNameUnchecked: true,
      });
      try {
         await publish(other);
         expect(await other.restart()).toBe(1);
         expect(held(other)).toEqual(before);
         expect(await rows(other)).toMatchObject({ rows: ['{"n":2}'] });
      } finally {
         await other.close();
      }
      expect(await rows(stand)).toMatchObject({ rows: ['{"n":1}'] });
   }, 60_000);

   it("is made no second time by a query where the version could not be loaded anew, and is loaded by a later round", async () => {
      await publish(stand);
      await stand.restart();
      const before = held(stand);
      project = "q";
      await holdUnder(["q"], stand);
      await lose(stand, before.save);
      isStoreDown = true;
      const ask = async () =>
         JSON.stringify(
            await rows(stand).catch((error: Error) => error.message),
         );
      expect(await ask()).toContain("Try again.");
      let told = "";
      await pollUntil(async () => {
         told = await ask();
         return !told.includes("Try again.");
      }, 20_000);
      expect(told).toContain("could not be made");
      expect(await ask()).toContain("could not be made again");
      expect(held(stand)).toEqual(before);

      const stop = stand.held.bindEvery(5);
      try {
         isStoreDown = false;
         await pollUntil(async () => held(stand).key !== before.key, 20_000);
      } finally {
         stop();
      }
      expect(await rows(stand)).toMatchObject({ rows: ['{"n":1}'] });
      expect(await stand.restart()).toBe(0);
   }, 60_000);

   it("is not taken for bound already, when its manifest is named again", async () => {
      await publish(stand);
      await stand.restart();
      const name = {
         environmentName: stand.held.all()[0]!.environmentName,
         packageName: "pkg",
         versionId: "1.0.0",
      };
      const tables: BindFrom = {
         from: "manifest",
         location: "host.json",
         digest: "0".repeat(64),
         tables: {},
         extracts: {},
      };
      expect(await stand.held.rebind(name, { tables })).toBeUndefined();
      expect(await stand.held.bindsTheSame(name, tables)).toBe(true);

      project = "q";
      await holdUnder(["q"], stand);
      await lose(stand, held(stand).save);
      const prepare = spyOn(stand.held, "prepare").mockRejectedValue(
         new NotMadeError("It cannot be.", {
            cause: undefined,
            isRefused: true,
         }),
      );
      try {
         await rows(stand).catch(() => undefined);
         await pollUntil(() => prepare.mock.calls.length > 0, 20_000);
         expect(prepare).toHaveBeenCalled();
         expect(await stand.held.bindsTheSame(name, tables)).toBe(false);
      } finally {
         prepare.mockRestore();
      }
   }, 60_000);

   it.each([
      ["is loaded again in rounds while a database is away", "triesAgain", 3],
      ["is not loaded again once it is refused", "isRefused", 1],
   ] as const)(
      "%s",
      async (_, why, loads) => {
         await publish(stand);
         await stand.restart();
         project = "q";
         await holdUnder(["q"], stand);
         await lose(stand, held(stand).save);
         const prepare = spyOn(stand.held, "prepare").mockRejectedValue(
            new NotMadeError("It cannot be.", {
               cause: undefined,
               [why]: true,
            }),
         );
         const stop = stand.held.bindEvery(5);
         try {
            await rows(stand).catch(() => undefined);
            await pollUntil(() => prepare.mock.calls.length >= loads, 20_000);
            await Bun.sleep(200);
            if (why === "isRefused") expect(prepare).toHaveBeenCalledTimes(1);
         } finally {
            stop();
            prepare.mockRestore();
         }
      },
      60_000,
   );
});
