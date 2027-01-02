// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A bind or a reload makes a new copy of a package. The copy that it replaces, and what
 * was held of it, must be free to go: a copy that holds the one before it makes a chain
 * that grows with each bind, for as long as the server runs.
 */

import { afterEach, beforeEach, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { VersionController } from "../../controller/version.controller";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { fakeOf } from "../../test_helpers/store_fakes";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { parsePackageName } from "../core/identity";
import { MANIFEST_HTTPS_FOR_TESTS } from "../materialization/run/manifest_loader";
import type { Package } from "../package/package";
import type { PackageAdmin } from "../server_root/environment_ports";

const TIMES = 6;
const MODEL = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend { measure: n is count() }`,
};

let stand: HeldServer;
let restore: () => void;
beforeEach(async () => {
   const { fetch } = MANIFEST_HTTPS_FOR_TESTS;
   MANIFEST_HTTPS_FOR_TESTS.fetch = (async () =>
      Response.json({ entries: {} })) as never;
   restore = () => (MANIFEST_HTTPS_FOR_TESTS.fetch = fetch);
   stand = await heldServer();
   await stand.server.seed();
});
afterEach(async () => {
   restore();
   await stand.close();
});

/** Each copy, and what is held of it, in the order that they served. */
class Served {
   readonly #copies: WeakRef<object>[] = [];
   readonly #records: WeakRef<object>[] = [];

   note(copy: Package): void {
      expect(copy).not.toBe(this.#copies.at(-1)?.deref() as Package);
      this.#copies.push(new WeakRef(copy));
      const held = stand.held.all()[0];
      if (held?.state === "loaded") {
         this.#records.push(new WeakRef(held.record));
      }
   }

   /** Which are still in memory, oldest first, once collecting frees no more. */
   async left() {
      // What a server does some time after each bind.
      await (
         stand.server.environment as unknown as {
            releaseAllRetiredConnectionGenerations(): Promise<void>;
         }
      ).releaseAllRetiredConnectionGenerations();
      const leftOf = (refs: readonly WeakRef<object>[]) => {
         const all = refs.map((ref) => ref.deref());
         const last = all.at(-1);
         // One record can serve more than one copy.
         return all.map((each) => each !== undefined && each !== last);
      };
      let left = { copies: [true], records: [true] };
      for (let i = 0; i < 40; i++) {
         left = {
            copies: leftOf(this.#copies),
            records: leftOf(this.#records),
         };
         if (![...left.copies, ...left.records].includes(true)) break;
         await new Promise((resolve) => setTimeout(resolve, 50));
         Bun.gc(true);
      }
      return left;
   }
}
const NONE = Array.from({ length: TIMES }, () => false);

it("lets go of each copy of a version that a bind replaces", async () => {
   const { server } = stand;
   const { environment } = server;
   await server.publish(MODEL);
   const controller = new VersionController(
      fakeOf<PackageAdmin>({
         publisherConfigIsFrozen: false,
         getEnvironment: async () => environment,
      }),
   );
   const served = new Served();
   for (let i = 0; i < TIMES; i++) {
      await controller.setManifest("e1", "pkg", "1.0.0", {
         manifestLocation: `https://host.example.test/${i}.json`,
      });
      served.note(environment.peekVersion("pkg", "1.0.0")!);
   }

   expect(await served.left()).toEqual({ copies: NONE, records: NONE });
});

it("lets go of each copy of a package with no version that a reload replaces", async () => {
   const { environment } = stand.server;
   const folder = path.join(fs.realpathSync(stand.directory), "source");
   writePackageFiles(folder, MODEL, { manifest: { name: "dev" } });
   await environment.setLiveRoot("dev", folder);
   await environment.addPackage("dev");
   const served = new Served();
   for (let i = 0; i < TIMES; i++) {
      served.note(
         await environment.getPackage(parsePackageName("dev"), true, {
            refreshSchemas: true,
         }),
      );
   }

   expect(await served.left()).toEqual({ copies: NONE, records: NONE });
});
