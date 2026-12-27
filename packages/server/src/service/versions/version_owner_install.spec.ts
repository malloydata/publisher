// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// docs/design/server-domain.md SD-I11: a compile started under an owner the
// version's slot no longer holds never becomes active; it compiles again,
// under the owner now held, and a host's version never reads this server's
// own store.

import { afterEach, describe, expect, it, spyOn } from "bun:test";
import {
   bootDomainServer,
   type DomainServer,
} from "../../test_helpers/domain_harness";
import { versionSlotOf } from "../../test_helpers/version_slot_state";
import type { Environment } from "../environment/environment";
import { LEGACY_HOST } from "./version_owner";

let server: DomainServer | undefined;
afterEach(async () => {
   await server?.close();
   server = undefined;
});

type CompileCopy = (...args: unknown[]) => Promise<unknown>;

describe("a version's compile and its owner", () => {
   it("compiles again when a host adopts the version while it compiles, without this server's store", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      await server.packages.addPackage("org", {
         name: "sales",
         location: server.source("sales", "1.0.0"),
      });
      const org: Environment = await server.environment("org");
      const versions = org.getVersionService()!;
      const first = (await versions.getLoaded("sales", "1.0.0"))!.loaded;
      versions.cache.evict("sales", "1.0.0");

      const target = org as unknown as { compileVersionCopy: CompileCopy };
      const original = target.compileVersionCopy.bind(org);
      const storedArgs: unknown[] = [];
      const compile = spyOn(target, "compileVersionCopy").mockImplementation(
         async (...args: unknown[]) => {
            storedArgs.push(args[6]);
            const compiled = await original(...args);
            // A host's adopt lands while the first compile runs.
            if (storedArgs.length === 1) {
               versionSlotOf(org, "sales", "1.0.0").owner = LEGACY_HOST;
            }
            return compiled;
         },
      );
      try {
         const loaded = (await versions.getLoaded("sales", "1.0.0"))!.loaded;
         expect(loaded).not.toBe(first);
         expect(compile).toHaveBeenCalledTimes(2);
         // The first read this server's store, as a standalone version's
         // load does; the one compiled again under the host does not.
         expect(storedArgs[0]).toBeInstanceOf(Promise);
         expect(storedArgs[1]).toBeUndefined();
      } finally {
         compile.mockRestore();
      }
   });

   it("compiles once when the owner holds", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      await server.packages.addPackage("org", {
         name: "sales",
         location: server.source("sales", "1.0.0"),
      });
      const org: Environment = await server.environment("org");
      const versions = org.getVersionService()!;
      await versions.getLoaded("sales", "1.0.0");
      versions.cache.evict("sales", "1.0.0");
      const compile = spyOn(
         org as unknown as { compileVersionCopy: CompileCopy },
         "compileVersionCopy",
      );
      try {
         await versions.getLoaded("sales", "1.0.0");
         expect(compile).toHaveBeenCalledTimes(1);
      } finally {
         compile.mockRestore();
      }
   });
});
