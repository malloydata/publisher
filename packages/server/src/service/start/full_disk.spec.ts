// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What becomes of a version whose compiled models cannot be written. */

import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { answerTo } from "../../test_helpers/every_query";
import { pollUntil } from "../../test_helpers/poll";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { withModel } from "../package/load_package";

const FILES = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend { measure: n is count() }`,
};
const NAME = { environmentName: "e1", packageName: "pkg", versionId: "1.0.0" };
const KEY = ["pkg", "1.0.0"] as const;

let stand: HeldServer;
let isFull: boolean;
beforeEach(async () => {
   isFull = false;
   stand = await heldServer((makeSaves) => async (request) => {
      if (!isFull) return makeSaves(request);
      throw Object.assign(
         new Error(
            `ENOSPC: no space left on device, write '${stand.directory}/x'`,
         ),
         { code: "ENOSPC", syscall: "write" },
      );
   });
});
afterEach(() => stand.close());

const versions = () => stand.server.environment.getVersionService()!;
const answer = async () =>
   withModel(
      (await versions().getLoaded(...KEY))!.loaded,
      "orders.malloy",
      (m) => answerTo(m!, "run: orders -> { aggregate: n }"),
   );
const thrownBy = (run: Promise<unknown>) =>
   run.then(
      () => "nothing",
      (error: unknown) => String(error),
   );

it("refuses a publish, and leaves no row of it", async () => {
   isFull = true;
   const why = await thrownBy(stand.server.publish(FILES));
   expect(why).not.toBe("nothing");
   expect(why).not.toContain(stand.directory);
   expect(await versions().activeVersions()).toEqual([]);
   expect(stand.held.all()).toEqual([]);
   isFull = false;
   await stand.server.publish(FILES);
   expect(await answer()).toMatchObject({ rows: ['{"n":3}'] });
});

it("says why a version whose models must be made does not answer, and it answers once there is room", async () => {
   await stand.server.publish(FILES);
   stand.held.release(NAME);
   unloadVersion(stand.server.environment, ...KEY);
   for (const each of fs.readdirSync(stand.directory)) {
      fs.rmSync(path.join(stand.directory, each), { recursive: true });
   }
   isFull = true;
   const why = await thrownBy(answer());
   expect(why).toContain("disk");
   expect(why).not.toContain(stand.directory);
   isFull = false;
   // A query starts the next try, and does not wait for it.
   const isBack = await pollUntil(
      () =>
         answer().then(
            () => true,
            () => false,
         ),
      20_000,
   );
   expect(isBack).toBe(true);
   expect(await answer()).toMatchObject({ rows: ['{"n":3}'] });
}, 60_000);
