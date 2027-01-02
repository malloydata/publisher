// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A save is lost, and what the version is made from gives another key now: its contract
 * holds the table under two projects, and the connection is configured for the other one.
 * The version is made again once, and from then on it is found under its new key.
 */

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { answerTo } from "../../test_helpers/every_query";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import type { StartingEnvironment } from "../environment/environment";
import { SaveStore } from "../compile/saves/save_store";
import { withModel } from "../package/load_package";

const FILES = { "users.malloy": "source: users is warehouse.table('d.users')" };
const STORED = ["env-1", "pkg", "1.0.0"] as const;

let stand: HeldServer;
/** The project that the connection is configured for. */
let project: string;
beforeEach(async () => {
   project = "p";
   stand = await heldServer(undefined, () => told(project));
   await publishUnderTwoProjects(stand);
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
async function publishUnderTwoProjects({ server }: HeldServer) {
   const { warehouse, store } = server;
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
   await server.publish(FILES);
   const contract = await server.contract();
   const [users, ...rest] = contract.inputs;
   expect(rest).toEqual([]);
   const under = (name: string) => {
      const handle = `${name}.d.users`;
      const schema = { ...(users!.schema as object), tablePath: handle };
      return { ...users!, handle, schema };
   };
   const both = {
      ...contract,
      inputs: [under("p"), under("q")],
   };
   const { contentHash } = (await rowOf(server))!;
   await store.deleteVersionContract(...STORED);
   await store.putCapturedVersionContract(...STORED, {
      contentHash,
      contract: JSON.stringify(both),
   });
}

const rowOf = async ({ environment }: HeldServer["server"]) =>
   (await environment.atStart().versions())[0];

const held = ({ held }: HeldServer) => {
   const [version] = held.all();
   if (version?.state !== "loaded") throw new Error(JSON.stringify(version));
   const { key, version: file } = version.record.current.compiled!;
   return { key, save: file.files[0]!.key };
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

describe("a lost save that gets another key", () => {
   it("is made once by a start, and found by the next ones", async () => {
      expect(await stand.restart()).toBe(1);
      expect(await stand.restart()).toBe(0);
      expect(await rows(stand)).toMatchObject({ rows: ['{"n":2}'] });
      const before = held(stand);

      project = "q";
      await lose(stand, before.save);
      expect(await stand.restart()).toBe(1);
      const after = held(stand);
      expect(after.key).not.toBe(before.key);
      expect(await rows(stand)).toMatchObject({ rows: ['{"n":1}'] });
      expect(await hasSave(stand, before.save)).toBe(false);

      expect([await stand.restart(), await stand.restart()]).toEqual([0, 0]);
      expect(held(stand)).toEqual(after);
   });
});
