// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { installSettings } from "../../test_helpers/settings_env";
import {
   recordSessionCapConnections,
   sessionCapFindingsOf,
} from "./cap_findings";
import { sessionBroker } from "./instance";

const noSessions = {
   open: () => Promise.reject(new Error("none")),
   reset: async () => undefined,
   lend: async () => undefined,
   cancel: async () => undefined,
   close: () => undefined,
   broken: () => true,
   isRefusal: () => false,
};

describe("sessions-cap-too-small", () => {
   // A federated build needs a build pool of 2: at 1 it is refused.
   let restore: (() => void) | undefined;
   beforeEach(() => {
      restore = installSettings({
         env: { PUBLISHER_SESSIONS_BUILD_POOL_SIZE: "1" },
      }).restore;
   });
   afterEach(() => restore?.());

   it("reports to an environment's packages the builds the broker refused for it, never another environment's", async () => {
      const broker = sessionBroker();
      const attach = (environment: string) =>
         broker.register<never>({
            groupKey: "duckdb-attach",
            connectionName: "warehouse",
            environment,
            reuse: false,
            driver: noSessions,
            attach: "build",
         });
      const refused = attach("e2");
      await refused.reserve("build", 1, "attach").catch(() => undefined);
      const e1 = {};
      const e2 = {};
      recordSessionCapConnections(e1, "e1");
      recordSessionCapConnections(e2, "e2");
      try {
         expect(sessionCapFindingsOf(e1)).toEqual([]);
         expect(sessionCapFindingsOf(e2)).toEqual([
            expect.objectContaining({
               code: "sessions-cap-too-small",
               environment: "e2",
               connection: "warehouse",
               cap: 1,
            }),
         ]);
         expect(sessionCapFindingsOf(e2)[0].message).toContain("buildPoolSize");
      } finally {
         await refused.close();
         broker.forgetRefusedAttaches("warehouse", "e2");
      }
      expect(sessionCapFindingsOf(e2)).toEqual([]);
   });
});
