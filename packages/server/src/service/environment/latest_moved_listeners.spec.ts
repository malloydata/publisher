// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A move of a package's `latest` is one event, `latestMoved`, fanned out to
 * every listener the store was given (addLatestMovedListener): adding one
 * never replaces another, and one that throws does not stop the rest.
 */

import { afterEach, describe, expect, it } from "bun:test";
import {
   bootDomainServer,
   type DomainServer,
} from "../../test_helpers/domain_harness";

let server: DomainServer | undefined;
afterEach(async () => {
   await server?.close();
   server = undefined;
});

describe("a move of latest", () => {
   it("reaches every listener, in order, past one that throws", async () => {
      server = await bootDomainServer([{ name: "org", packages: ["anchor"] }]);
      await server.settle();
      await server.packages.addPackage("org", {
         name: "anchor",
         location: server.source("anchor", "2.0.0"),
      });
      await server.settle();
      const heard: string[] = [];
      server.store.addLatestMovedListener(() => {
         heard.push("first");
         throw new Error("a listener that fails");
      });
      server.store.addLatestMovedListener(
         async (environmentName, packageName, versionId) => {
            heard.push(`second ${environmentName}/${packageName}@${versionId}`);
         },
      );
      await server.versions.setLatest("org", "anchor", { version: "1.0.0" });
      expect(heard).toEqual(["first", "second org/anchor@1.0.0"]);
   });
});
